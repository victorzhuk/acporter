//! `acporter setup` acceptance scenarios over a disposable home: dry-run
//! purity, guarded writes, readback evidence and rollback. The default tier
//! runs headless; the `#[ignore]d` host tier launches `pi`, `codex` or
//! `dsh` and asserts its prerequisites instead of skipping.

use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::SystemTime,
};

use serde_json::Value;

const EXE: &str = env!("CARGO_BIN_EXE_acporter");

/// The shared Pi fixture written by the rollback scenarios, pretty-printed
/// the way `acporter setup` serializes: two-space indent, no trailing
/// newline.
const PI_FIXTURE: &str = r#"{
  "mcpServers": {
    "other": {
      "command": "/bin/true"
    }
  }
}"#;

/// The same fixture with the `acporter` registration added inside
/// `mcpServers`, without the trailing newline `setup` writes for Pi.
fn pi_fixture_with_entry() -> String {
    let mut value: Value = serde_json::from_str(PI_FIXTURE).expect("fixture parses");
    value["mcpServers"]["acporter"] = serde_json::json!({
        "command": EXE,
        "args": ["stdio-bridge"]
    });
    serde_json::to_string_pretty(&value).expect("fixture serializes")
}

/// Host-tier scenarios assert their prerequisites instead of skipping; the
/// version line is also the `SETUP_RECORD` version column.
fn require(program: &str) -> String {
    let output = Command::new(program)
        .arg("--version")
        .env("LANG", "C")
        .output()
        .unwrap_or_else(|error| panic!("{program} must be on PATH: {error}"));
    assert!(
        output.status.success(),
        "{program} --version failed; install it to run the host tier: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stdout = stdout.trim();
    if stdout.is_empty() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        stderr.trim().to_string()
    } else {
        stdout.to_string()
    }
}

/// One `acporter setup` child over a clean environment: a disposable home,
/// the test process `PATH`, and no daemon in the runtime directory. Extra
/// pairs override the base ones, so a scenario can prepend a shim `bin` to
/// `PATH` or pin `PI_CODING_AGENT_DIR`.
fn run(home: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let runtime = home.join("run");
    fs::create_dir_all(&runtime).expect("runtime directory");
    set_mode(&runtime, 0o700);
    let mut command = Command::new(EXE);
    command
        .args(args)
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("LANG", "C")
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_STATE_HOME", home.join("state"));
    if let Some(tmp) = std::env::var_os("TMPDIR") {
        command.env("TMPDIR", tmp);
    }
    for (name, value) in env {
        command.env(name, value);
    }
    command.output().expect("acporter runs")
}

fn json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "stdout is one JSON line ({error}): {:?} / stderr {:?}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn stderr_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("mode set");
}

/// Every regular file under `root` as `relative path -> (bytes, mode, mtime)`.
type Tree = BTreeMap<String, (Vec<u8>, u32, SystemTime)>;

fn tree(root: &Path) -> Tree {
    let mut files = BTreeMap::new();
    collect(root, root, &mut files);
    files
}

fn collect(root: &Path, dir: &Path, files: &mut Tree) {
    for entry in fs::read_dir(dir).expect("directory listing") {
        let entry = entry.expect("directory entry");
        let path = entry.path();
        let kind = entry.file_type().expect("file type");
        if kind.is_dir() {
            collect(root, &path, files);
        } else if kind.is_file() {
            let meta = fs::metadata(&path).expect("file metadata");
            let relative = path
                .strip_prefix(root)
                .expect("path below the root")
                .to_string_lossy()
                .into_owned();
            files.insert(
                relative,
                (
                    fs::read(&path).expect("file bytes"),
                    meta.permissions().mode() & 0o7777,
                    meta.modified().expect("mtime"),
                ),
            );
        }
    }
}

/// `(bytes, mode, inode, mtime)` of one existing file.
fn stat(path: &Path) -> (Vec<u8>, u32, u64, SystemTime) {
    let meta = fs::metadata(path).expect("file exists");
    (
        fs::read(path).expect("file bytes"),
        meta.permissions().mode() & 0o7777,
        meta.ino(),
        meta.modified().expect("mtime"),
    )
}

/// Writes `pi` or `omp` under the sandbox home and returns its path.
fn write_agent_fixture(home: &Path, agent_dir: &str, text: &str) -> PathBuf {
    let agent = home.join(agent_dir);
    fs::create_dir_all(&agent).expect("agent directory");
    let destination = agent.join("mcp.json");
    fs::write(&destination, text).expect("fixture written");
    destination
}

#[test]
fn dry_run_reports_the_destination_and_writes_nothing() {
    let home = tempfile::tempdir().expect("temporary home");
    let before = tree(home.path());
    let dry = run(home.path(), &["setup", "omp", "--dry-run"], &[]);
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let report = json(&dry);
    assert_eq!(report["host"], "omp");
    assert_eq!(report["action"], "add");
    assert_eq!(report["dryRun"], true);
    assert!(report.get("evidence").is_none());
    let destination = report["destination"]
        .as_str()
        .expect("destination")
        .to_string();
    assert_eq!(tree(home.path()), before, "the dry run wrote files");
    assert!(!Path::new(&destination).exists());
    let real = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(real.status.code(), Some(0), "{}", stderr_of(&real));
    assert_eq!(
        json(&real)["destination"].as_str(),
        Some(destination.as_str())
    );

    let home = tempfile::tempdir().expect("temporary home");
    let before = tree(home.path());
    let dry = run(home.path(), &["setup", "codex", "--dry-run"], &[]);
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let report = json(&dry);
    assert_eq!(
        report["destination"].as_str(),
        Some(
            home.path()
                .join(".codex/config.toml")
                .to_str()
                .expect("utf-8 home")
        )
    );
    let dry = run(
        home.path(),
        &["setup", "codex", "--profile", "work", "--dry-run"],
        &[],
    );
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let report = json(&dry);
    assert_eq!(report["profile"], "work");
    assert_eq!(
        report["destination"].as_str(),
        Some(
            home.path()
                .join(".codex/work.config.toml")
                .to_str()
                .expect("utf-8 home")
        )
    );
    assert_eq!(tree(home.path()), before, "the dry run wrote files");

    let home = tempfile::tempdir().expect("temporary home");
    let before = tree(home.path());
    let dry = run(
        home.path(),
        &["setup", "dsh", "--profile", "acp", "--dry-run"],
        &[],
    );
    assert_eq!(dry.status.code(), Some(1));
    assert!(
        stderr_of(&dry).contains("does not exist under"),
        "{}",
        stderr_of(&dry)
    );
    assert_eq!(tree(home.path()), before, "the dry run wrote files");
}

#[test]
fn second_run_writes_nothing() {
    let home = tempfile::tempdir().expect("temporary home");
    let first = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(first.status.code(), Some(0), "{}", stderr_of(&first));
    let report = json(&first);
    assert_eq!(report["action"], "added");
    assert_eq!(report["entry"]["command"], EXE);
    assert_eq!(report["entry"]["args"][0], "stdio-bridge");
    assert!(report.get("dryRun").is_none());
    assert_eq!(report["evidence"], "config readback, bridge tools/list");
    let destination = PathBuf::from(report["destination"].as_str().expect("destination"));
    let before = stat(&destination);
    let second = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(second.status.code(), Some(0), "{}", stderr_of(&second));
    assert_eq!(json(&second)["action"], "unchanged");
    assert_eq!(stat(&destination), before);
}

#[test]
fn unrelated_entries_and_order_survive() {
    let home = tempfile::tempdir().expect("temporary home");
    let original = serde_json::json!({
        "$schema": "https://openai.com/codex/mcp-config.schema.json",
        "mcpServers": {
            "zeta": {"command": "/bin/true", "args": ["one"]},
            "alpha": {"command": "/bin/echo"}
        }
    });
    let original_text = serde_json::to_string_pretty(&original).expect("fixture serializes");
    let destination = write_agent_fixture(home.path(), ".omp/agent", &original_text);
    set_mode(&destination, 0o600);

    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));

    let mut expected = original.clone();
    expected["mcpServers"]["acporter"] = serde_json::json!({
        "command": EXE,
        "args": ["stdio-bridge"]
    });
    let expected_text = serde_json::to_string_pretty(&expected).expect("expectation serializes");
    assert_eq!(
        fs::read_to_string(&destination).expect("destination read"),
        expected_text,
        "the original text must survive with the entry appended inside mcpServers"
    );
    assert_eq!(
        fs::metadata(&destination)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o7777,
        0o600
    );
}

#[test]
fn conflicting_entry_is_preserved() {
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(
        home.path(),
        ".omp/agent",
        r#"{"mcpServers":{"acporter":{"command":"/usr/bin/false"}}}"#,
    );
    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(1));
    let text = stderr_of(&output);
    assert!(
        text.contains("already registers acporter with a different command"),
        "{text}"
    );
    assert!(
        text.contains(destination.to_str().expect("utf-8 home")),
        "{text}"
    );
    assert!(text.contains("; nothing was changed"), "{text}");
    assert_eq!(
        fs::read(&destination).expect("destination read"),
        br#"{"mcpServers":{"acporter":{"command":"/usr/bin/false"}}}"#
    );
}

#[test]
fn disabled_entry_is_reported() {
    let home = tempfile::tempdir().expect("temporary home");
    let original = serde_json::json!({
        "mcpServers": {
            "acporter": {"command": EXE, "args": ["stdio-bridge"]}
        },
        "disabledServers": ["acporter"]
    });
    let original_text = serde_json::to_string(&original).expect("fixture serializes");
    let destination = write_agent_fixture(home.path(), ".omp/agent", &original_text);
    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(1));
    let text = stderr_of(&output);
    assert!(text.contains("disables acporter"), "{text}");
    assert!(
        text.contains(destination.to_str().expect("utf-8 home")),
        "{text}"
    );
    assert_eq!(
        fs::read(&destination).expect("destination read"),
        original_text.as_bytes()
    );
}

#[test]
fn unparseable_file_is_reported() {
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(home.path(), ".omp/agent", "{ this is not json");
    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(1));
    let text = stderr_of(&output);
    assert!(text.contains("not a JSON object"), "{text}");
    assert!(
        text.contains(destination.to_str().expect("utf-8 home")),
        "{text}"
    );
    assert_eq!(
        fs::read(&destination).expect("destination read"),
        b"{ this is not json"
    );
}

#[test]
fn omp_profile_from_environment_and_flag() {
    let home = tempfile::tempdir().expect("temporary home");
    let output = run(home.path(), &["setup", "omp"], &[("OMP_PROFILE", "work")]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let report = json(&output);
    let expected = home.path().join(".omp/profiles/work/agent/mcp.json");
    assert_eq!(
        report["destination"].as_str(),
        Some(expected.to_str().expect("utf-8 home"))
    );
    assert_eq!(report["profile"], "work");
    assert!(expected.is_file());
    let agent_mode = fs::metadata(expected.parent().expect("parent exists"))
        .expect("agent directory")
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(agent_mode, 0o700);

    let output = run(
        home.path(),
        &["setup", "omp", "--profile", "other"],
        &[("OMP_PROFILE", "work")],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let report = json(&output);
    let expected = home.path().join(".omp/profiles/other/agent/mcp.json");
    assert_eq!(
        report["destination"].as_str(),
        Some(expected.to_str().expect("utf-8 home"))
    );
    assert_eq!(report["profile"], "other");
    assert!(expected.is_file());
}

#[test]
fn codex_profile_file_is_the_destination() {
    let home = tempfile::tempdir().expect("temporary home");
    let codex_home = home.path().join(".codex");
    fs::create_dir_all(&codex_home).expect("codex home");
    let base = codex_home.join("config.toml");
    let original = b"# codex fixture\n\n[unrelated]\nname = \"fixture\"\n";
    fs::write(&base, original).expect("fixture written");
    let output = run(
        home.path(),
        &["setup", "codex", "--profile", "work"],
        &[("CODEX_HOME", codex_home.to_str().expect("utf-8 home"))],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let report = json(&output);
    assert_eq!(report["entry"]["command"], EXE);
    let profiled = codex_home.join("work.config.toml");
    let text = fs::read_to_string(&profiled).expect("profile file read");
    assert!(text.contains("[mcp_servers.acporter]"), "{text}");
    assert_eq!(
        fs::read(&base).expect("base read"),
        original,
        "the base file must not change"
    );
}

#[test]
fn omp_accepts_a_matching_codex_import() {
    let home = tempfile::tempdir().expect("temporary home");
    let codex_home = home.path().join(".codex");
    fs::create_dir_all(&codex_home).expect("codex home");
    let config =
        format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n");
    fs::write(codex_home.join("config.toml"), config).expect("fixture written");
    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let report = json(&output);
    assert_eq!(report["action"], "unchanged");
    assert!(!home.path().join(".omp/agent/mcp.json").exists());
}

#[test]
fn backup_failure_changes_nothing() {
    let home = tempfile::tempdir().expect("temporary home");
    let backups = home.path().join("state/acporter/setup/backups");
    fs::create_dir_all(backups.parent().expect("parent exists")).expect("state directory");
    fs::write(&backups, b"not a directory").expect("backups blocker written");
    let output = run(home.path(), &["setup", "omp"], &[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr_of(&output).contains("cannot verify a private backup"),
        "{}",
        stderr_of(&output)
    );
    assert!(!home.path().join(".omp/agent/mcp.json").exists());
    let agent = home.path().join(".omp/agent");
    if agent.is_dir() {
        for entry in fs::read_dir(&agent).expect("agent listing") {
            let name = entry.expect("entry").file_name();
            assert!(
                !name.to_string_lossy().starts_with(".acporter-setup-"),
                "temp file {name:?} left behind"
            );
        }
    }
}

#[test]
#[ignore]
fn pi_lists_tools_and_repeat_writes_nothing() {
    require("pi");
    let home = tempfile::tempdir().expect("temporary home");
    let dry = run(home.path(), &["setup", "pi", "--dry-run"], &[]);
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let dry_report = json(&dry);
    assert_eq!(dry_report["action"], "add");
    let destination = PathBuf::from(dry_report["destination"].as_str().expect("destination"));
    let real = run(home.path(), &["setup", "pi"], &[]);
    assert_eq!(real.status.code(), Some(0), "{}", stderr_of(&real));
    let report = json(&real);
    assert_eq!(report["action"], "added");
    assert_eq!(
        report["destination"].as_str(),
        Some(destination.to_str().expect("utf-8 home"))
    );
    let evidence = report["evidence"].as_str().expect("evidence");
    assert!(evidence.starts_with("pi mcp list"), "{evidence}");
    let before = stat(&destination);
    let repeat = run(home.path(), &["setup", "pi"], &[]);
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(json(&repeat)["action"], "unchanged");
    assert_eq!(stat(&destination), before);
}

#[test]
#[ignore]
fn codex_lists_tools_and_repeat_writes_nothing() {
    require("codex");
    let home = tempfile::tempdir().expect("temporary home");
    let dry = run(home.path(), &["setup", "codex", "--dry-run"], &[]);
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let dry_report = json(&dry);
    assert_eq!(dry_report["action"], "add");
    let destination = PathBuf::from(dry_report["destination"].as_str().expect("destination"));
    let real = run(home.path(), &["setup", "codex"], &[]);
    assert_eq!(real.status.code(), Some(0), "{}", stderr_of(&real));
    let report = json(&real);
    assert_eq!(report["action"], "added");
    assert_eq!(
        report["destination"].as_str(),
        Some(destination.to_str().expect("utf-8 home"))
    );
    let evidence = report["evidence"].as_str().expect("evidence");
    assert!(evidence.starts_with("codex mcp get"), "{evidence}");
    let before = stat(&destination);
    let repeat = run(home.path(), &["setup", "codex"], &[]);
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(json(&repeat)["action"], "unchanged");
    assert_eq!(stat(&destination), before);
}

#[test]
#[ignore]
fn dsh_row_is_read_back_and_repeat_writes_nothing() {
    require("dsh");
    let home = tempfile::tempdir().expect("temporary home");
    let dsh_home = home.path().join(".dsh");
    let dsh_home = dsh_home.to_str().expect("utf-8 home");
    let dump = Command::new("dsh")
        .args(["--profile", "acp", "--dump-config"])
        .env("HOME", home.path())
        .env("DSH_HOME", dsh_home)
        .output()
        .expect("dsh runs");
    assert_eq!(
        dump.status.code(),
        Some(0),
        "dsh profile bootstrap: {}",
        String::from_utf8_lossy(&dump.stderr)
    );
    let package = home.path().join(".dsh/profiles/acp/package.json");
    assert!(
        package.is_file(),
        "dsh did not create {}",
        package.display()
    );
    let dry = run(
        home.path(),
        &["setup", "dsh", "--profile", "acp", "--dry-run"],
        &[("DSH_HOME", dsh_home)],
    );
    assert_eq!(dry.status.code(), Some(0), "{}", stderr_of(&dry));
    let dry_report = json(&dry);
    assert_eq!(dry_report["action"], "add");
    let destination = PathBuf::from(dry_report["destination"].as_str().expect("destination"));
    let real = run(
        home.path(),
        &["setup", "dsh", "--profile", "acp"],
        &[("DSH_HOME", dsh_home)],
    );
    assert_eq!(real.status.code(), Some(0), "{}", stderr_of(&real));
    let report = json(&real);
    assert_eq!(report["action"], "added");
    assert_eq!(
        report["destination"].as_str(),
        Some(destination.to_str().expect("utf-8 home"))
    );
    let evidence = report["evidence"].as_str().expect("evidence");
    assert!(evidence.starts_with("dsh --dump-config"), "{evidence}");
    let before = stat(&destination);
    let repeat = run(
        home.path(),
        &["setup", "dsh", "--profile", "acp"],
        &[("DSH_HOME", dsh_home)],
    );
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(json(&repeat)["action"], "unchanged");
    assert_eq!(stat(&destination), before);
}

#[test]
#[ignore]
fn failed_verification_restores_previous_state() {
    let home = tempfile::tempdir().expect("temporary home");
    let bin = home.path().join("bin");
    fs::create_dir_all(&bin).expect("shim directory");
    let shim = bin.join("pi");
    fs::write(&shim, "#!/bin/sh\nexit 1\n").expect("shim written");
    set_mode(&shim, 0o755);
    let destination = write_agent_fixture(home.path(), ".pi/agent", PI_FIXTURE);
    set_mode(&destination, 0o640);
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let output = run(home.path(), &["setup", "pi"], &[("PATH", path.as_str())]);
    assert_eq!(output.status.code(), Some(1));
    let text = stderr_of(&output);
    assert!(text.contains("pi mcp list"), "{text}");
    assert!(text.contains("previous state restored"), "{text}");
    assert_eq!(
        fs::read(&destination).expect("destination read"),
        PI_FIXTURE.as_bytes()
    );
    assert_eq!(
        fs::metadata(&destination)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o7777,
        0o640
    );
    let backups = home.path().join("state/acporter/setup/backups");
    for entry in fs::read_dir(&backups).expect("backups listing") {
        let name = entry.expect("entry").file_name();
        assert!(
            !name.to_string_lossy().starts_with("backup-"),
            "backup {name:?} kept"
        );
    }
}

#[test]
#[ignore]
fn edit_during_verification_keeps_the_intervening_edit() {
    let home = tempfile::tempdir().expect("temporary home");
    let bin = home.path().join("bin");
    fs::create_dir_all(&bin).expect("shim directory");
    let shim = bin.join("pi");
    fs::write(
        &shim,
        "#!/bin/sh\nprintf '\\n' >> \"$PI_CODING_AGENT_DIR/mcp.json\"\nexit 1\n",
    )
    .expect("shim written");
    set_mode(&shim, 0o755);
    let destination = write_agent_fixture(home.path(), ".pi/agent", PI_FIXTURE);
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let agent_dir = home.path().join(".pi/agent");
    let output = run(
        home.path(),
        &["setup", "pi"],
        &[
            ("PATH", path.as_str()),
            (
                "PI_CODING_AGENT_DIR",
                agent_dir.to_str().expect("utf-8 home"),
            ),
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    let text = stderr_of(&output);
    assert!(text.contains("changed after the update"), "{text}");
    let backup = text
        .split("previous bytes are in ")
        .nth(1)
        .expect("backup path named on stderr")
        .trim()
        .to_string();
    let expected = format!("{}\n\n", pi_fixture_with_entry());
    assert_eq!(
        fs::read(&destination).expect("destination read"),
        expected.as_bytes()
    );
    assert_eq!(
        fs::read(Path::new(&backup).join("previous")).expect("backup read"),
        PI_FIXTURE.as_bytes()
    );
}

#[test]
#[ignore]
fn four_host_acceptance_matrix() {
    for host in ["pi", "codex", "omp", "dsh"] {
        let version = require(host);
        let home = tempfile::tempdir().expect("temporary home");
        let mut args: Vec<&str> = vec!["setup", host];
        if host == "dsh" {
            args.extend(["--profile", "acp"]);
            let dsh_home = home.path().join(".dsh");
            let dump = Command::new("dsh")
                .args(["--profile", "acp", "--dump-config"])
                .env("HOME", home.path())
                .env("DSH_HOME", &dsh_home)
                .output()
                .expect("dsh runs");
            assert_eq!(
                dump.status.code(),
                Some(0),
                "dsh profile bootstrap: {}",
                String::from_utf8_lossy(&dump.stderr)
            );
            assert!(
                dsh_home.join("profiles/acp/package.json").is_file(),
                "dsh did not create the acp profile"
            );
        }
        let output = run(home.path(), &args, &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{host}: {}",
            stderr_of(&output)
        );
        let report = json(&output);
        let action = report["action"].as_str().expect("action");
        let destination = report["destination"].as_str().expect("destination");
        let evidence = report["evidence"].as_str().expect("evidence");
        assert_eq!(action, "added", "{host}");
        println!("SETUP_RECORD | {host} | {version} | {destination} | {action} | {evidence}");
    }
}
