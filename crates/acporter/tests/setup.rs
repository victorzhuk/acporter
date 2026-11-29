//! `acporter setup` acceptance over a disposable home: the printed
//! registration, the verify verdicts and the five-host matrix. The default
//! tier runs headless. The `#[ignore]d` host tier applies the printed
//! registration with `pi`, `codex`, `omp`, `dsh` and `agy` and asserts its
//! prerequisites instead of skipping.

use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::SystemTime,
};

use serde_json::{Value, json};

const EXE: &str = env!("CARGO_BIN_EXE_acporter");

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

/// The base environment of a setup child and of the native `mcp add`
/// commands: a disposable home, the test process `PATH`, and no daemon in
/// the runtime directory.
fn base_env(command: &mut Command, home: &Path) {
    let runtime = home.join("run");
    fs::create_dir_all(&runtime).expect("runtime directory");
    set_mode(&runtime, 0o700);
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("LANG", "C")
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_STATE_HOME", home.join("state"));
    if let Some(tmp) = std::env::var_os("TMPDIR") {
        command.env("TMPDIR", tmp);
    }
}

/// One `acporter setup` child over the base environment. Extra pairs
/// override the base ones, so a scenario can pin `PI_CODING_AGENT_DIR`.
fn run(home: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(EXE);
    command.args(args);
    base_env(&mut command, home);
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

/// Writes the agy fixture `mcp_config.json` under the sandbox home.
fn write_agy_fixture(home: &Path, text: &str) -> PathBuf {
    let config = home.join(".gemini/config");
    fs::create_dir_all(&config).expect("config directory");
    let destination = config.join("mcp_config.json");
    fs::write(&destination, text).expect("fixture written");
    destination
}

/// Writes the Codex fixture `config.toml` under the sandbox home.
fn write_codex_fixture(home: &Path, text: &str) -> PathBuf {
    let codex = home.join(".codex");
    fs::create_dir_all(&codex).expect("codex home");
    let destination = codex.join("config.toml");
    fs::write(&destination, text).expect("fixture written");
    destination
}

/// Writes an executable fake `codex` under `<home>/bin` that prints `body`
/// for any invocation, and returns its directory for `PATH`.
fn write_codex_fake(home: &Path, body: &str) -> PathBuf {
    let bin = home.join("bin");
    fs::create_dir_all(&bin).expect("fake bin directory");
    let fake = bin.join("codex");
    fs::write(&fake, body).expect("fake codex written");
    set_mode(&fake, 0o755);
    bin
}

/// One `codex mcp get acporter --json` body carrying the given
/// `tool_timeout_sec` and `disabled_reason` JSON fragments; `None` omits
/// the field.
fn codex_get_body(timeout: Option<&str>, disabled_reason: Option<&str>) -> String {
    let reason = disabled_reason
        .map(|value| format!("\"disabled_reason\": {value}, "))
        .unwrap_or_default();
    let timeout_field = timeout
        .map(|value| format!("\"tool_timeout_sec\": {value}, "))
        .unwrap_or_default();
    format!(
        "#!/bin/sh\ncat <<'EOF'\n{{\"enabled\": true, {reason}{timeout_field}\"transport\": {{\"type\": \"stdio\", \"command\": \"{EXE}\", \"args\": [\"stdio-bridge\"]}}}}\nEOF\n"
    )
}

/// The test process `PATH` with `dir` prepended.
fn path_with(dir: &Path) -> String {
    format!(
        "{}:{}",
        dir.display(),
        std::env::var("PATH").unwrap_or_default()
    )
}

/// Creates the dsh profile `acp` so `setup dsh --profile acp` resolves a
/// destination without the dsh binary.
fn prepare_dsh(home: &Path) -> PathBuf {
    let profile = home.join(".dsh/profiles/acp");
    fs::create_dir_all(&profile).expect("profile directory");
    fs::write(profile.join("package.json"), "{}").expect("profile marker");
    profile.join("cordis.patch.yml")
}

/// The first fenced block with `language` in an instruction.
fn block(instruction: &str, language: &str) -> String {
    let fence = format!("```{language}");
    let mut lines = instruction.lines().skip_while(|line| *line != fence);
    lines.next();
    lines
        .take_while(|line| !line.starts_with("```"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Asserts `expected` appears as one whole stdout line.
fn assert_line(output: &Output, expected: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        stdout.lines().any(|line| line == expected),
        "stdout misses {expected:?}:\n{stdout}"
    );
}

/// Asserts `expected` appears as one stdout line up to its indentation.
fn assert_trimmed_line(output: &Output, expected: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        stdout.lines().any(|line| line.trim() == expected),
        "stdout misses {expected:?}:\n{stdout}"
    );
}

/// The dsh row of another registration, as patch YAML.
fn plain_row(command: &str) -> String {
    format!(
        "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: {command}\n    args:\n      - stdio-bridge\n"
    )
}

fn omp_registration() -> String {
    json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"]}}}).to_string()
}

#[test]
fn instructions_name_the_registration_and_write_nothing() {
    for host in ["agy", "codex", "pi", "omp", "dsh"] {
        let home = tempfile::tempdir().expect("temporary home");
        let mut args: Vec<&str> = vec!["setup", host];
        let flag = if host == "dsh" {
            prepare_dsh(home.path());
            args.extend(["--profile", "acp"]);
            " --profile acp"
        } else {
            ""
        };
        let before = tree(home.path());
        let output = run(home.path(), &args, &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{host}: {}",
            stderr_of(&output)
        );
        assert_eq!(String::from_utf8_lossy(&output.stderr), "", "{host}");
        assert_eq!(tree(home.path()), before, "{host} wrote files");
        let target = if host == "dsh" {
            "dsh profile acp"
        } else {
            host
        };
        assert_line(
            &output,
            &format!("Register acporter in {target} as a stdio MCP server."),
        );
        assert_line(
            &output,
            "Pass: exit 0 and one JSON line with \"status\":\"registered\".",
        );
        assert_line(
            &output,
            "If it fails: read stderr, repair only the acporter entry, keep every other",
        );
        assert_line(&output, "setting, print no secret, and verify again.");
        assert_line(&output, &format!("acporter setup {host}{flag} --verify"));
        match host {
            "agy" => {
                assert_line(&output, &format!("agy mcp add acporter {EXE} stdio-bridge"));
                assert_line(
                    &output,
                    &format!(
                        "This writes {}.",
                        home.path().join(".gemini/config/mcp_config.json").display()
                    ),
                );
            }
            "codex" => {
                assert_line(
                    &output,
                    &format!("codex mcp add acporter -- {EXE} stdio-bridge"),
                );
                assert_line(
                    &output,
                    &format!(
                        "This writes {}.",
                        home.path().join(".codex/config.toml").display()
                    ),
                );
                assert_line(
                    &output,
                    &format!(
                        "Set tool_timeout_sec = 1865 on [mcp_servers.acporter] in {}. Codex otherwise applies its default tool timeout and can cancel a valid first turn.",
                        home.path().join(".codex/config.toml").display()
                    ),
                );
            }
            "pi" => {
                assert_line(
                    &output,
                    &format!("pi mcp add acporter -- {EXE} stdio-bridge"),
                );
                assert_line(
                    &output,
                    &format!(
                        "This writes {}.",
                        home.path().join(".pi/agent/mcp.json").display()
                    ),
                );
            }
            "omp" => {
                assert_line(
                    &output,
                    &format!(
                        "1. Register: merge this member into \"mcpServers\" of {}. Create the file and the table when absent, and keep the other servers.",
                        home.path().join(".omp/agent/mcp.json").display()
                    ),
                );
                assert_trimmed_line(&output, &format!("\"command\": \"{EXE}\","));
                assert_trimmed_line(&output, "\"args\": [\"stdio-bridge\"]");
            }
            "dsh" => {
                assert_line(
                    &output,
                    &format!(
                        "1. Register: put this row in {} after the rows it already has. A file that holds only `[]` is replaced by the row; keep its leading comments.",
                        home.path()
                            .join(".dsh/profiles/acp/cordis.patch.yml")
                            .display()
                    ),
                );
                assert_trimmed_line(&output, &format!("command: '{EXE}'"));
                assert_trimmed_line(&output, "- stdio-bridge");
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn profiles_name_their_destination() {
    for env_name in ["", "OMP_PROFILE", "PI_PROFILE"] {
        let home = tempfile::tempdir().expect("temporary home");
        let env: &[(&str, &str)] = match env_name {
            "" => &[],
            name => &[(name, "work")],
        };
        let args: &[&str] = match env_name {
            "" => &["setup", "omp", "--profile", "work"],
            _ => &["setup", "omp"],
        };
        let output = run(home.path(), args, env);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{env_name}: {}",
            stderr_of(&output)
        );
        assert_line(
            &output,
            "Register acporter in omp profile work as a stdio MCP server.",
        );
        assert_line(
            &output,
            &format!(
                "1. Register: merge this member into \"mcpServers\" of {}. Create the file and the table when absent, and keep the other servers.",
                home.path()
                    .join(".omp/profiles/work/agent/mcp.json")
                    .display()
            ),
        );
        assert_line(&output, "acporter setup omp --profile work --verify");
    }

    let home = tempfile::tempdir().expect("temporary home");
    let output = run(
        home.path(),
        &["setup", "codex", "--profile", "work"],
        &[(
            "CODEX_HOME",
            home.path().join(".codex").to_str().expect("utf-8 home"),
        )],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_line(
        &output,
        "Register acporter in codex profile work as a stdio MCP server.",
    );
    assert_line(
        &output,
        &format!(
            "This writes {}.",
            home.path().join(".codex/config.toml").display()
        ),
    );
    assert_line(
        &output,
        &format!(
            "Set tool_timeout_sec = 1865 on [mcp_servers.acporter] in {}. Codex otherwise applies its default tool timeout and can cancel a valid first turn.",
            home.path().join(".codex/work.config.toml").display()
        ),
    );
    assert_line(
        &output,
        &format!(
            "Profile work keys overlay {}: a key the profile file sets wins, and keys it omits remain from the base entry.",
            home.path().join(".codex/config.toml").display()
        ),
    );
    assert_line(&output, "acporter setup codex --profile work --verify");
}

#[test]
fn verify_reports_the_registration_without_writing() {
    let fixture = omp_registration();

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(home.path(), ".omp/agent", &fixture);
    let before = stat(&destination);
    let output = run(home.path(), &["setup", "omp", "--verify"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "omp",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "config readback, bridge tools/list",
        })
    );
    assert_eq!(stat(&destination), before, "verify wrote the file");
    let repeat = run(home.path(), &["setup", "omp", "--verify"], &[]);
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(repeat.stdout, output.stdout, "the second verify differs");

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(home.path(), ".omp/profiles/work/agent", &fixture);
    let output = run(
        home.path(),
        &["setup", "omp", "--profile", "work", "--verify"],
        &[],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "omp",
            "profile": "work",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "config readback, bridge tools/list",
        })
    );

    let home = tempfile::tempdir().expect("temporary home");
    write_codex_fixture(
        home.path(),
        &format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n"),
    );
    let output = run(home.path(), &["setup", "omp", "--verify"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "omp",
            "destination": home.path().join(".omp/agent/mcp.json").to_string_lossy(),
            "status": "registered",
            "evidence": "config readback, bridge tools/list",
        })
    );
    assert!(!home.path().join(".omp/agent/mcp.json").exists());
}

#[test]
fn verify_refuses_each_bad_state_without_writing() {
    fn other_command_fixture() -> String {
        json!({"mcpServers": {"acporter": {"command": "/bin/other", "args": ["stdio-bridge"]}}})
            .to_string()
    }

    fn expect_refusal(
        home: &Path,
        args: &[&str],
        host: &str,
        destination: &Path,
        fragment: &str,
        before: &Tree,
    ) {
        let output = run(home, args, &[]);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{host}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{host} wrote stdout");
        let text = stderr_of(&output);
        assert!(
            text.starts_with(&format!("acporter: setup {host}: ")),
            "{host}: {text}"
        );
        assert!(text.contains(fragment), "{host}: {text}");
        assert!(
            text.contains(destination.to_str().expect("utf-8 destination")),
            "{host}: {text}"
        );
        assert_eq!(&tree(home), before, "{host} verify wrote");
    }

    for (host, args, destination, dsh) in [
        (
            "agy",
            vec!["setup", "agy", "--verify"],
            ".gemini/config/mcp_config.json",
            false,
        ),
        (
            "codex",
            vec!["setup", "codex", "--verify"],
            ".codex/config.toml",
            false,
        ),
        (
            "pi",
            vec!["setup", "pi", "--verify"],
            ".pi/agent/mcp.json",
            false,
        ),
        (
            "omp",
            vec!["setup", "omp", "--verify"],
            ".omp/agent/mcp.json",
            false,
        ),
        (
            "dsh",
            vec!["setup", "dsh", "--profile", "acp", "--verify"],
            ".dsh/profiles/acp/cordis.patch.yml",
            true,
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = if dsh {
            prepare_dsh(home.path())
        } else {
            home.path().join(destination)
        };
        let before = tree(home.path());
        expect_refusal(
            home.path(),
            &args,
            host,
            &destination,
            "does not register acporter",
            &before,
        );
    }

    type FixtureWriter = fn(&Path) -> PathBuf;
    let writers: &[(&str, &[&str], FixtureWriter)] = &[
        ("pi", &["setup", "pi", "--verify"], |home: &Path| {
            write_agent_fixture(home, ".pi/agent", &other_command_fixture())
        }),
        ("omp", &["setup", "omp", "--verify"], |home: &Path| {
            write_agent_fixture(home, ".omp/agent", &other_command_fixture())
        }),
        ("agy", &["setup", "agy", "--verify"], |home: &Path| {
            write_agy_fixture(home, &other_command_fixture())
        }),
    ];
    for (host, args, write) in writers {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write(home.path());
        let before = tree(home.path());
        expect_refusal(
            home.path(),
            args,
            host,
            &destination,
            "already registers acporter with a different command",
            &before,
        );
    }

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_codex_fixture(
        home.path(),
        "[mcp_servers.acporter]\ncommand = \"/bin/other\"\nargs = [\"stdio-bridge\"]\n",
    );
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "codex", "--verify"],
        "codex",
        &destination,
        "already registers acporter with a different command",
        &before,
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = prepare_dsh(home.path());
    fs::write(&destination, plain_row("/bin/other")).expect("fixture written");
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "dsh", "--profile", "acp", "--verify"],
        "dsh",
        &destination,
        "already registers acporter with a different command",
        &before,
    );

    let disabled_fixture = json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"], "enabled": false}}}).to_string();
    for (host, args, agent_dir) in [
        ("pi", vec!["setup", "pi", "--verify"], ".pi/agent"),
        ("omp", vec!["setup", "omp", "--verify"], ".omp/agent"),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write_agent_fixture(home.path(), agent_dir, &disabled_fixture);
        let before = tree(home.path());
        expect_refusal(
            home.path(),
            &args,
            host,
            &destination,
            "disables acporter",
            &before,
        );
    }

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agy_fixture(
        home.path(),
        &format!(
            r#"{{"mcpServers":{{"acporter":{{"command":"{EXE}","args":["stdio-bridge"],"disabled":true}}}}}}"#
        ),
    );
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "agy", "--verify"],
        "agy",
        &destination,
        "disables acporter",
        &before,
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_codex_fixture(
        home.path(),
        &format!(
            "[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\nenabled = false\n"
        ),
    );
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "codex", "--verify"],
        "codex",
        &destination,
        "disables acporter",
        &before,
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = prepare_dsh(home.path());
    fs::write(
        &destination,
        format!("{}  disabled: true\n", plain_row(EXE)),
    )
    .expect("fixture written");
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "dsh", "--profile", "acp", "--verify"],
        "dsh",
        &destination,
        "disables acporter",
        &before,
    );

    let writers: &[(&str, &[&str], FixtureWriter)] = &[
        ("pi", &["setup", "pi", "--verify"], |home: &Path| {
            write_agent_fixture(home, ".pi/agent", "{ this is not json")
        }),
        ("omp", &["setup", "omp", "--verify"], |home: &Path| {
            write_agent_fixture(home, ".omp/agent", "{ this is not json")
        }),
        ("agy", &["setup", "agy", "--verify"], |home: &Path| {
            write_agy_fixture(home, "{ this is not json")
        }),
    ];
    for (host, args, write) in writers {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write(home.path());
        let before = tree(home.path());
        expect_refusal(
            home.path(),
            args,
            host,
            &destination,
            "not a JSON object",
            &before,
        );
    }

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_codex_fixture(home.path(), "[mcp_servers.acporter");
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "codex", "--verify"],
        "codex",
        &destination,
        "invalid TOML",
        &before,
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = prepare_dsh(home.path());
    fs::write(&destination, "{oops").expect("fixture written");
    let before = tree(home.path());
    expect_refusal(
        home.path(),
        &["setup", "dsh", "--profile", "acp", "--verify"],
        "dsh",
        &destination,
        "cannot use",
        &before,
    );
}

#[test]
fn codex_verify_requires_the_tool_timeout_and_a_null_disabled_reason() {
    let refusal = "set tool_timeout_sec to at least 1865 in the effective acporter entry";
    let enabled_config =
        format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n");
    for (name, timeout) in [
        ("missing", None),
        ("too small", Some("300")),
        ("fractional", Some("300.5")),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        write_codex_fixture(home.path(), &enabled_config);
        let bin = write_codex_fake(home.path(), &codex_get_body(timeout, Some("null")));
        let path = path_with(&bin);
        let before = tree(home.path());
        let output = run(
            home.path(),
            &["setup", "codex", "--verify"],
            &[("PATH", &path)],
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "{name}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{name} wrote stdout");
        let text = stderr_of(&output);
        assert!(
            text.starts_with("acporter: setup codex: "),
            "{name}: {text}"
        );
        assert!(text.contains(refusal), "{name}: {text}");
        assert_eq!(&tree(home.path()), &before, "{name} verify wrote");
    }

    let sufficient_config = format!("{enabled_config}tool_timeout_sec = 1865\n");
    for (name, body) in [
        ("null reason", codex_get_body(Some("1865"), Some("null"))),
        ("absent reason", codex_get_body(Some("1865"), None)),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write_codex_fixture(home.path(), &sufficient_config);
        let bin = write_codex_fake(home.path(), &body);
        let path = path_with(&bin);
        let before = tree(home.path());
        let output = run(
            home.path(),
            &["setup", "codex", "--verify"],
            &[("PATH", &path)],
        );
        assert_eq!(
            output.status.code(),
            Some(0),
            "{name}: {}",
            stderr_of(&output)
        );
        assert_eq!(
            json(&output),
            json!({
                "host": "codex",
                "destination": destination.to_string_lossy(),
                "status": "registered",
                "evidence": "codex mcp get",
            })
        );
        assert_eq!(tree(home.path()), before, "{name} verify wrote");
    }

    let home = tempfile::tempdir().expect("temporary home");
    write_codex_fixture(home.path(), &sufficient_config);
    let bin = write_codex_fake(
        home.path(),
        &codex_get_body(Some("1865"), Some("\"awaiting approval\"")),
    );
    let path = path_with(&bin);
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "codex", "--verify"],
        &[("PATH", &path)],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let text = stderr_of(&output);
    assert!(text.starts_with("acporter: setup codex: "), "{text}");
    assert!(text.contains("the registration is disabled"), "{text}");
    assert_eq!(&tree(home.path()), &before, "verify wrote");

    // The profile file supplies the timeout over a base entry without one.
    let home = tempfile::tempdir().expect("temporary home");
    let codex_home = home.path().join(".codex");
    fs::create_dir_all(&codex_home).expect("codex home");
    fs::write(
        codex_home.join("config.toml"),
        format!("{enabled_config}[features]\nfoo = \"bar\"\n"),
    )
    .expect("base written");
    let destination = codex_home.join("work.config.toml");
    fs::write(
        &destination,
        "[mcp_servers.acporter]\ntool_timeout_sec = 1865\n",
    )
    .expect("profile written");
    let bin = write_codex_fake(home.path(), &codex_get_body(Some("1865"), Some("null")));
    let path = path_with(&bin);
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "codex", "--profile", "work", "--verify"],
        &[
            ("CODEX_HOME", codex_home.to_str().expect("utf-8 home")),
            ("PATH", &path),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "codex",
            "profile": "work",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "codex mcp get",
        })
    );
    assert_eq!(tree(home.path()), before, "verify wrote");
}

#[test]
#[ignore]
fn host_acceptance_matrix() {
    for host in ["pi", "codex", "omp", "dsh", "agy"] {
        let version = require(host);
        let home = tempfile::tempdir().expect("temporary home");
        let profile: &[&str] = if host == "dsh" {
            &["--profile", "acp"]
        } else {
            &[]
        };
        if host == "dsh" {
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

        let mut args: Vec<&str> = vec!["setup", host];
        args.extend_from_slice(profile);
        let instruction = run(home.path(), &args, &[]);
        assert_eq!(
            instruction.status.code(),
            Some(0),
            "{host}: {}",
            stderr_of(&instruction)
        );
        let stdout = String::from_utf8_lossy(&instruction.stdout).into_owned();
        let destination = match host {
            "agy" | "codex" | "pi" => {
                let line = block(&stdout, "sh");
                let mut parts = line.split_whitespace();
                let program = parts.next().expect("the register program");
                let mut command = Command::new(program);
                command.args(parts);
                base_env(&mut command, home.path());
                let applied = command.output().expect("the native mcp add runs");
                assert_eq!(
                    applied.status.code(),
                    Some(0),
                    "{host} mcp add: {}",
                    String::from_utf8_lossy(&applied.stderr)
                );
                match host {
                    "agy" => home.path().join(".gemini/config/mcp_config.json"),
                    "codex" => home.path().join(".codex/config.toml"),
                    _ => home.path().join(".pi/agent/mcp.json"),
                }
            }
            "omp" => {
                let member = block(&stdout, "json");
                let agent = home.path().join(".omp/agent");
                fs::create_dir_all(&agent).expect("agent directory");
                let path = agent.join("mcp.json");
                fs::write(&path, format!("{{\"mcpServers\": {{\n{member}\n}}}}\n"))
                    .expect("omp fixture written");
                path
            }
            "dsh" => {
                let row = block(&stdout, "yaml");
                let path = home.path().join(".dsh/profiles/acp/cordis.patch.yml");
                let existing = fs::read_to_string(&path).unwrap_or_default();
                let text = if existing.is_empty() {
                    row
                } else if let Some(head) = existing
                    .strip_suffix("[]\n")
                    .or_else(|| existing.strip_suffix("[]"))
                {
                    format!("{head}{row}")
                } else {
                    format!("{existing}\n{row}")
                };
                fs::write(&path, text).expect("dsh patch written");
                path
            }
            _ => unreachable!(),
        };

        if host == "codex" {
            // The printed instruction also sets the tool timeout; apply it
            // to the entry `codex mcp add` just wrote.
            let text = fs::read_to_string(&destination).expect("codex config written");
            let updated = text.replacen(
                "[mcp_servers.acporter]",
                "[mcp_servers.acporter]\ntool_timeout_sec = 1865",
                1,
            );
            assert_ne!(text, updated, "codex mcp add wrote no acporter entry");
            fs::write(&destination, updated).expect("codex timeout written");
        }

        let before = stat(&destination);
        let mut verify_args: Vec<&str> = vec!["setup", host, "--verify"];
        verify_args.extend_from_slice(profile);
        let verified = run(home.path(), &verify_args, &[]);
        assert_eq!(
            verified.status.code(),
            Some(0),
            "{host} verify: {}",
            stderr_of(&verified)
        );
        let report = json(&verified);
        assert_eq!(report["status"], "registered", "{host}");
        let evidence = report["evidence"].as_str().expect("evidence").to_owned();
        assert_eq!(
            evidence,
            match host {
                "pi" => "pi mcp list",
                "codex" => "codex mcp get",
                "omp" => "config readback, bridge tools/list",
                "dsh" => "dsh --dump-config, bridge tools/list",
                "agy" => "agy mcp list, bridge tools/list",
                _ => unreachable!(),
            },
            "{host}"
        );
        let repeat = run(home.path(), &verify_args, &[]);
        assert_eq!(
            repeat.status.code(),
            Some(0),
            "{host} repeat: {}",
            stderr_of(&repeat)
        );
        assert_eq!(repeat.stdout, verified.stdout, "{host} verify differs");
        assert_eq!(stat(&destination), before, "{host} verify wrote");
        println!(
            "SETUP_RECORD | {host} | {version} | {} | registered | {evidence}",
            destination.display()
        );
    }
}
