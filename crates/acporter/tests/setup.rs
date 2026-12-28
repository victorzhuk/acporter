//! `acporter setup` acceptance over a disposable home: the printed
//! registration, the verify verdicts and the six-host matrix. The default
//! tier runs headless. The `#[ignore]`d host tier applies the printed
//! registration with `pi`, `codex`, `omp`, `dsh`, `agy` and `droid` and
//! asserts its prerequisites instead of skipping.

use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    thread,
    time::{Duration, Instant, SystemTime},
};

use serde_json::{Value, json};

const EXE: &str = env!("CARGO_BIN_EXE_acporter");

mod support;

/// The three tools the telemetry probe lists exactly.
const TELEMETRY_TOOLS: [&str; 3] = ["acp_telemetry", "acp_history", "acp_events"];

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
    let mut command = Command::new(support::tested_exe());
    command.args(args);
    base_env(&mut command, home);
    for (name, value) in env {
        command.env(name, value);
    }
    command.output().expect("acporter runs")
}

/// One `acporter setup` child over the base environment, started in `cwd`.
fn run_from(cwd: &Path, home: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(EXE);
    command.args(args).current_dir(cwd);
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

/// Writes an executable fake `program` under `<home>/bin` that prints
/// `body` for any invocation, and returns its directory for `PATH`.
fn write_fake(home: &Path, program: &str, body: &str) -> PathBuf {
    let bin = home.join("bin");
    fs::create_dir_all(&bin).expect("fake bin directory");
    let fake = bin.join(program);
    fs::write(&fake, body).expect("fake written");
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

/// One `codex mcp get acporter-telemetry --json` body with the required
/// timeout and the telemetry launch.
fn codex_telemetry_get_body() -> String {
    format!(
        "#!/bin/sh\ncat <<'EOF'\n{{\"enabled\": true, \"tool_timeout_sec\": 1865, \"transport\": {{\"type\": \"stdio\", \"command\": \"{EXE}\", \"args\": [\"telemetry-bridge\"]}}}}\nEOF\n"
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

/// Writes the droid fixture `.factory/mcp.json` under the sandbox home.
fn write_droid_fixture(home: &Path, text: &str) -> PathBuf {
    write_droid_file(&home.join(".factory/mcp.json"), text)
}

/// Writes a droid fixture at an explicit path; a project layer or an
/// override destination does not sit under the home.
fn write_droid_file(path: &Path, text: &str) -> PathBuf {
    fs::create_dir_all(path.parent().expect("fixture parent")).expect("factory directory");
    fs::write(path, text).expect("fixture written");
    path.to_path_buf()
}

/// One stored acporter entry as droid writes it, with `extra` overlaid.
fn droid_registration(extra: &[(&str, Value)]) -> String {
    let mut entry = json!({
        "type": "stdio",
        "command": EXE,
        "args": ["stdio-bridge"],
        "disabled": false,
    });
    for (name, value) in extra {
        entry[name] = value.clone();
    }
    json!({"mcpServers": {"acporter": entry}}).to_string()
}

/// The connected row `droid mcp list` prints for the registered launch.
const DROID_CONNECTED_ROW: &str = "acporter  connected  user    stdio          4  2025-11-25";

/// One `droid mcp list` body: the status header plus `rows`, and when
/// `record_env` is set the child logs `cwd=<dir>`, its
/// `FACTORY_HOME_OVERRIDE`, and its locale and arguments to the file named
/// by `ACP_FAKE_LOG`.
fn droid_list_body(rows: &str, record_env: bool) -> String {
    let record = if record_env {
        "if [ -n \"$ACP_FAKE_LOG\" ]; then\n  printf 'cwd=%s\\n' \"$(pwd)\" >> \"$ACP_FAKE_LOG\"\n  printf 'override=%s\\n' \"${FACTORY_HOME_OVERRIDE-}\" >> \"$ACP_FAKE_LOG\"\n  printf '%s|%s|%s\\n' \"$LC_ALL\" \"$LANG\" \"$*\" >> \"$ACP_FAKE_LOG\"\nfi\n"
    } else {
        ""
    };
    format!(
        "#!/bin/sh\n{record}cat <<'EOF'\nConnecting to configured MCP servers to check status...\nSERVER    STATUS     SOURCE  TRANSPORT  TOOLS  PROTOCOL\n{rows}\nEOF\n"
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

/// A JSON host table holding one matching telemetry entry for `name`.
fn telemetry_table(name: &str) -> String {
    json!({"mcpServers": {name: {"command": EXE, "args": ["telemetry-bridge"]}}}).to_string()
}

#[test]
fn instructions_name_the_registration_and_write_nothing() {
    for host in ["agy", "codex", "pi", "omp", "dsh", "droid"] {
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
            "droid" => {
                assert_line(
                    &output,
                    &format!("droid mcp add acporter {EXE} stdio-bridge"),
                );
                assert_line(
                    &output,
                    &format!(
                        "This writes {}.",
                        home.path().join(".factory/mcp.json").display()
                    ),
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn telemetry_instructions_print_the_read_only_bridge_and_write_nothing() {
    for host in ["agy", "codex", "pi", "omp", "dsh", "droid"] {
        let home = tempfile::tempdir().expect("temporary home");
        let mut args: Vec<&str> = vec!["setup", host, "--telemetry"];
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
            &format!("Register acporter-telemetry in {target} as a read-only stdio MCP server."),
        );
        assert_line(
            &output,
            &format!("acporter setup {host}{flag} --telemetry --verify"),
        );
        assert_line(
            &output,
            "If it fails: read stderr, repair only the acporter-telemetry entry, keep every other",
        );
        match host {
            "agy" => assert_line(
                &output,
                &format!("agy mcp add acporter-telemetry {EXE} telemetry-bridge"),
            ),
            "codex" => {
                assert_line(
                    &output,
                    &format!("codex mcp add acporter-telemetry -- {EXE} telemetry-bridge"),
                );
                assert_line(
                    &output,
                    &format!(
                        "Set tool_timeout_sec = 1865 on [mcp_servers.acporter-telemetry] in {}.",
                        home.path().join(".codex/config.toml").display()
                    ),
                );
                assert!(
                    !String::from_utf8_lossy(&output.stdout).contains("first turn"),
                    "{host} telemetry mentions a turn"
                );
            }
            "pi" => assert_line(
                &output,
                &format!("pi mcp add acporter-telemetry -- {EXE} telemetry-bridge"),
            ),
            "omp" => {
                assert_trimmed_line(&output, "\"acporter-telemetry\": {");
                assert_trimmed_line(&output, &format!("\"command\": \"{EXE}\","));
                assert_trimmed_line(&output, "\"args\": [\"telemetry-bridge\"]");
            }
            "dsh" => {
                assert_trimmed_line(&output, "- id: mcp-acporter-telemetry");
                assert_trimmed_line(&output, "serverName: acporter-telemetry");
                assert_trimmed_line(&output, "- telemetry-bridge");
            }
            "droid" => assert_line(
                &output,
                &format!("droid mcp add acporter-telemetry {EXE} telemetry-bridge"),
            ),
            _ => unreachable!(),
        }
    }
}

#[test]
fn telemetry_flags_reject_fleet_and_repeats_without_writing() {
    for (args, fragment) in [
        (
            vec!["setup", "omp", "--telemetry", "--telemetry"],
            "invalid arguments",
        ),
        (vec!["setup", "omp", "--fleet"], "invalid arguments"),
        (
            vec!["setup", "omp", "--fleet", "x", "--fleet", "y"],
            "invalid arguments",
        ),
        (
            vec!["setup", "omp", "--fleet", "Bad_Name"],
            "invalid arguments",
        ),
        (vec!["setup", "omp", "--fleet", ""], "invalid arguments"),
        (
            vec!["setup", "omp", "--telemetry", "--fleet"],
            "accepts --telemetry or --fleet, not both",
        ),
        (
            vec!["setup", "omp", "--telemetry", "--fleet", "x"],
            "accepts --telemetry or --fleet, not both",
        ),
        (
            vec!["setup", "omp", "--fleet", "x", "--telemetry"],
            "accepts --telemetry or --fleet, not both",
        ),
        (vec!["setup", "dsh", "--fleet"], "invalid arguments"),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let before = tree(home.path());
        let output = run(home.path(), &args, &[]);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{args:?} wrote stdout");
        let text = stderr_of(&output);
        assert!(text.starts_with("acporter: "), "{args:?}: {text}");
        assert!(text.contains(fragment), "{args:?}: {text}");
        assert_eq!(tree(home.path()), before, "{args:?} wrote files");
    }

    // The selected profile and telemetry mode both reach the printed command.
    let home = tempfile::tempdir().expect("temporary home");
    let output = run(
        home.path(),
        &["setup", "omp", "--profile", "work", "--telemetry"],
        &[],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_line(
        &output,
        "Register acporter-telemetry in omp profile work as a read-only stdio MCP server.",
    );
    assert_line(
        &output,
        "acporter setup omp --profile work --telemetry --verify",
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
}

#[test]
fn fleet_instructions_name_the_registration_and_write_nothing() {
    for host in ["agy", "codex", "pi", "omp", "dsh", "droid"] {
        let home = tempfile::tempdir().expect("temporary home");
        let mut args: Vec<&str> = vec!["setup", host, "--fleet", "review"];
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
            &format!("acporter setup {host}{flag} --fleet review --verify"),
        );
        match host {
            "agy" => assert_line(
                &output,
                &format!("agy mcp add acporter {EXE} stdio-bridge --fleet review"),
            ),
            "codex" => assert_line(
                &output,
                &format!("codex mcp add acporter -- {EXE} stdio-bridge --fleet review"),
            ),
            "pi" => assert_line(
                &output,
                &format!("pi mcp add acporter -- {EXE} stdio-bridge --fleet review"),
            ),
            "omp" | "droid" => {
                assert_trimmed_line(&output, &format!("\"command\": \"{EXE}\","));
                if host == "droid" {
                    assert_trimmed_line(&output, "\"acporter\": {");
                    assert_trimmed_line(&output, "\"type\": \"stdio\",");
                    assert_trimmed_line(
                        &output,
                        "\"args\": [\"stdio-bridge\", \"--fleet\", \"review\"],",
                    );
                    assert_trimmed_line(&output, "\"disabled\": false");
                } else {
                    assert_trimmed_line(
                        &output,
                        "\"args\": [\"stdio-bridge\", \"--fleet\", \"review\"]",
                    );
                }
            }
            "dsh" => {
                assert_trimmed_line(&output, "- stdio-bridge");
                assert_trimmed_line(&output, "- --fleet");
                assert_trimmed_line(&output, "- 'review'");
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn fleet_flags_conflict_with_a_registered_fleet() {
    fn json_fixture(args: &[&str]) -> String {
        json!({"mcpServers": {"acporter": {"command": EXE, "args": args}}}).to_string()
    }
    fn toml_fixture(args: &[&str]) -> String {
        let list = args
            .iter()
            .map(|arg| format!("\"{arg}\""))
            .collect::<Vec<_>>()
            .join(", ");
        format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [{list}]\n")
    }
    fn droid_fixture(args: &[&str]) -> String {
        json!({"mcpServers": {"acporter": {"type": "stdio", "command": EXE, "args": args, "disabled": false}}})
            .to_string()
    }
    fn dsh_row(args: &[&str]) -> String {
        let items = args
            .iter()
            .map(|arg| format!("      - {arg}\n"))
            .collect::<String>();
        format!(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: '{EXE}'\n    args:\n{items}"
        )
    }
    type Writer = fn(&Path, &str) -> PathBuf;
    let hosts: &[(&str, &[&str], Writer)] = &[
        (
            "pi",
            &["setup", "pi", "--verify"],
            |home: &Path, text: &str| write_agent_fixture(home, ".pi/agent", text),
        ),
        (
            "omp",
            &["setup", "omp", "--verify"],
            |home: &Path, text: &str| write_agent_fixture(home, ".omp/agent", text),
        ),
        ("agy", &["setup", "agy", "--verify"], write_agy_fixture),
        (
            "codex",
            &["setup", "codex", "--verify"],
            write_codex_fixture,
        ),
        (
            "droid",
            &["setup", "droid", "--verify"],
            write_droid_fixture,
        ),
    ];
    for (host, base_args, write) in hosts {
        let mut args: Vec<&str> = base_args.to_vec();
        args.extend(["--fleet", "review"]);
        for stored in [&["stdio-bridge"][..], &["stdio-bridge", "--fleet", "audit"]] {
            let fixture = match *host {
                "codex" => toml_fixture(stored),
                "droid" => droid_fixture(stored),
                _ => json_fixture(stored),
            };
            let home = tempfile::tempdir().expect("temporary home");
            write(home.path(), &fixture);
            let before = tree(home.path());
            let output = run_from(home.path(), home.path(), &args, &[]);
            assert_eq!(
                output.status.code(),
                Some(1),
                "{host} over {stored:?}: {}",
                stderr_of(&output)
            );
            assert_eq!(output.stdout, b"", "{host} wrote stdout");
            let text = stderr_of(&output);
            assert!(
                text.starts_with(&format!("acporter: setup {host}: ")),
                "{host}: {text}"
            );
            assert!(
                text.contains("already registers acporter with a different command"),
                "{host}: {text}"
            );
            assert_eq!(&tree(home.path()), &before, "{host} verify wrote");
        }
    }
    for stored in [&["stdio-bridge"][..], &["stdio-bridge", "--fleet", "audit"]] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = prepare_dsh(home.path());
        fs::write(&destination, dsh_row(stored)).expect("dsh patch written");
        let before = tree(home.path());
        let output = run_from(
            home.path(),
            home.path(),
            &[
                "setup",
                "dsh",
                "--profile",
                "acp",
                "--verify",
                "--fleet",
                "review",
            ],
            &[],
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "dsh over {stored:?}: {}",
            stderr_of(&output)
        );
        assert!(
            stderr_of(&output).contains("already registers acporter with a different command"),
            "dsh over {stored:?}"
        );
        assert_eq!(&tree(home.path()), &before, "dsh verify wrote");
    }
}

/// One Dsh fixture family: classification and composed `--dump-config`
/// readback reject foreign transport, a `url`, and duplicate rows, and
/// accept the matching stdio row, without writing.
#[test]
fn dsh_rejects_foreign_transport_url_and_duplicate_rows() {
    let valid = plain_row(EXE);
    let with_line =
        |line: &str| valid.replacen("    command:", &format!("    {line}\n    command:"), 1);
    let cases = [
        ("matching stdio", valid.clone(), true),
        ("explicit sse", with_line("transport: sse"), false),
        ("url", with_line("url: http://127.0.0.1:9/mcp"), false),
        ("duplicate rows", format!("{valid}{valid}"), false),
    ];
    let dump = |row: &str| format!("#!/bin/sh\ncat <<'EOF'\n{row}EOF\n");
    let args = ["setup", "dsh", "--profile", "acp", "--verify"];

    // The variant patch is classified before the fake dump is read.
    for (label, row, accepted) in &cases {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = prepare_dsh(home.path());
        fs::write(&destination, row).expect("dsh patch written");
        let bin = write_fake(home.path(), "dsh", &dump(&cases[0].1));
        let path = path_with(&bin);
        let before = tree(home.path());
        let output = run(home.path(), &args, &[("PATH", path.as_str())]);
        if *accepted {
            assert_eq!(
                output.status.code(),
                Some(0),
                "patch {label}: {}",
                stderr_of(&output)
            );
        } else {
            assert_eq!(
                output.status.code(),
                Some(1),
                "patch {label}: {}",
                stderr_of(&output)
            );
            assert_eq!(output.stdout, b"", "patch {label} wrote stdout");
            let text = stderr_of(&output);
            assert!(
                text.starts_with("acporter: setup dsh: "),
                "patch {label}: {text}"
            );
            if *label == "duplicate rows" {
                assert!(
                    text.contains(&format!(
                        "cannot use {}: lists 2 acporter rows",
                        destination.display()
                    )),
                    "patch {label}: {text}"
                );
            } else {
                assert!(
                    text.contains("already registers acporter with a different command"),
                    "patch {label}: {text}"
                );
            }
        }
        assert_eq!(tree(home.path()), before, "patch {label} wrote files");
    }

    // A valid patch proves the refusal comes from the composed readback.
    for (label, row, accepted) in &cases {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = prepare_dsh(home.path());
        fs::write(&destination, &valid).expect("dsh patch written");
        let bin = write_fake(home.path(), "dsh", &dump(row));
        let path = path_with(&bin);
        let before = tree(home.path());
        let output = run(home.path(), &args, &[("PATH", path.as_str())]);
        if *accepted {
            assert_eq!(
                output.status.code(),
                Some(0),
                "dump {label}: {}",
                stderr_of(&output)
            );
        } else {
            assert_eq!(
                output.status.code(),
                Some(1),
                "dump {label}: {}",
                stderr_of(&output)
            );
            assert_eq!(output.stdout, b"", "dump {label} wrote stdout");
            let text = stderr_of(&output);
            assert!(
                text.starts_with("acporter: setup dsh: "),
                "dump {label}: {text}"
            );
            assert!(
                text.contains("the effective acporter registration comes from"),
                "dump {label}: {text}"
            );
        }
        assert_eq!(tree(home.path()), before, "dump {label} wrote files");
    }
}

#[test]
fn telemetry_verify_distinguishes_bare_and_mismatched_without_writing() {
    for (host, args, dsh) in [
        (
            "agy",
            vec!["setup", "agy", "--telemetry", "--verify"],
            false,
        ),
        (
            "codex",
            vec!["setup", "codex", "--telemetry", "--verify"],
            false,
        ),
        ("pi", vec!["setup", "pi", "--telemetry", "--verify"], false),
        (
            "omp",
            vec!["setup", "omp", "--telemetry", "--verify"],
            false,
        ),
        (
            "dsh",
            vec![
                "setup",
                "dsh",
                "--profile",
                "acp",
                "--telemetry",
                "--verify",
            ],
            true,
        ),
        (
            "droid",
            vec!["setup", "droid", "--telemetry", "--verify"],
            false,
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        if dsh {
            prepare_dsh(home.path());
        }
        let before = tree(home.path());
        let output = run(home.path(), &args, &[]);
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
        assert!(
            text.contains("does not register acporter-telemetry"),
            "{host}: {text}"
        );
        assert_eq!(tree(home.path()), before, "{host} verify wrote");
    }

    // A file holding only the session registration is bare for telemetry.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(home.path(), ".omp/agent", &omp_registration());
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "omp", "--telemetry", "--verify"],
        &[],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert!(stderr_of(&output).contains("does not register acporter-telemetry"));
    assert_eq!(tree(home.path()), before, "verify wrote");

    // A telemetry entry with another launch is a conflict.
    let mismatched = |name: &str| {
        json!({"mcpServers": {name: {"command": "/bin/other", "args": ["telemetry-bridge"]}}})
            .to_string()
    };
    for (host, args, write) in [
        (
            "pi",
            vec!["setup", "pi", "--telemetry", "--verify"],
            &(|home: &Path| {
                write_agent_fixture(home, ".pi/agent", &mismatched("acporter-telemetry"))
            }) as &dyn Fn(&Path) -> PathBuf,
        ),
        (
            "omp",
            vec!["setup", "omp", "--telemetry", "--verify"],
            &|home: &Path| {
                write_agent_fixture(home, ".omp/agent", &mismatched("acporter-telemetry"))
            },
        ),
        (
            "agy",
            vec!["setup", "agy", "--telemetry", "--verify"],
            &|home: &Path| write_agy_fixture(home, &mismatched("acporter-telemetry")),
        ),
        (
            "codex",
            vec!["setup", "codex", "--telemetry", "--verify"],
            &|home: &Path| {
                write_codex_fixture(
                    home,
                    "[mcp_servers.acporter-telemetry]\ncommand = \"/bin/other\"\nargs = [\"telemetry-bridge\"]\n",
                )
            },
        ),
        (
            "dsh",
            vec![
                "setup",
                "dsh",
                "--profile",
                "acp",
                "--telemetry",
                "--verify",
            ],
            &|home: &Path| {
                let destination = prepare_dsh(home);
                fs::write(
                    &destination,
                    "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter-telemetry\n    command: /bin/other\n    args:\n      - telemetry-bridge\n",
                )
                .expect("fixture written");
                destination
            },
        ),
        (
            "droid",
            vec!["setup", "droid", "--telemetry", "--verify"],
            &|home: &Path| {
                write_droid_fixture(
                    home,
                    r#"{"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": "/bin/other", "args": ["telemetry-bridge"], "disabled": false}}}"#,
                )
            },
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write(home.path());
        let before = tree(home.path());
        let output = run(home.path(), &args, &[]);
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
        assert!(
            text.contains("already registers acporter-telemetry with a different command"),
            "{host}: {text}"
        );
        assert!(
            text.contains(destination.to_str().expect("utf-8 destination")),
            "{host}: {text}"
        );
        assert_eq!(tree(home.path()), before, "{host} verify wrote");
    }
}

#[test]
fn telemetry_verify_names_registration_on_early_failures() {
    // A missing host fails before the bridge probe.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".pi/agent",
        &telemetry_table("acporter-telemetry"),
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "pi", "--telemetry", "--verify"],
        &[("PATH", "/nonexistent")],
    );
    assert_eq!(output.status.code(), Some(1), "pi: {}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "pi wrote stdout");
    let text = stderr_of(&output);
    assert!(text.contains("acporter-telemetry"), "pi: {text}");
    assert!(text.contains("pi is not on PATH"), "pi: {text}");
    assert_eq!(tree(home.path()), before, "pi verify wrote");

    // omp skips the PATH host check; a relative runtime fails the
    // bridge before its MCP handshake.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".omp/agent",
        &telemetry_table("acporter-telemetry"),
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "omp", "--telemetry", "--verify"],
        &[("XDG_RUNTIME_DIR", "relative/runtime")],
    );
    assert_eq!(output.status.code(), Some(1), "omp: {}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "omp wrote stdout");
    let text = stderr_of(&output);
    assert!(text.contains("acporter-telemetry"), "omp: {text}");
    assert!(
        text.contains("telemetry-bridge") && text.contains("did not list"),
        "omp: {text}"
    );
    assert!(!text.contains("first turn"), "omp: {text}");
    assert!(!text.contains("tool timeout"), "omp: {text}");
    assert!(!text.contains("tool_timeout_sec"), "omp: {text}");
    assert_eq!(tree(home.path()), before, "omp verify wrote");
}

/// One fake `pi mcp list --json` body with `servers` rows.
fn pi_servers_body(servers: &[Value]) -> String {
    json!({"servers": servers}).to_string()
}

/// One `pi mcp list --json` server row; `transport` omitted when absent.
fn pi_row(name: &str, transport: Option<&str>, source: &str, tools: &[&str]) -> Value {
    let mut row = json!({
        "name": name,
        "enabled": true,
        "state": "connected",
        "source": source,
        "tools": tools,
    });
    if let Some(launch) = transport {
        row["transport"] = json!(launch);
    }
    row
}

#[test]
fn telemetry_verify_refuses_a_foreign_pi_transport_without_writing() {
    // The configuration file holds the matching telemetry launch, yet pi
    // reports no transport, or a different native command. Verify refuses
    // both with the same static message and writes nothing.
    for transport in [None, Some("/bin/other telemetry-bridge")] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write_agent_fixture(
            home.path(),
            ".pi/agent",
            &telemetry_table("acporter-telemetry"),
        );
        let row = pi_row(
            "acporter-telemetry",
            transport,
            &destination.to_string_lossy(),
            &TELEMETRY_TOOLS,
        );
        let body = pi_servers_body(&[row]);
        let bin = write_fake(
            home.path(),
            "pi",
            &format!("#!/bin/sh\ncat <<'EOF'\n{body}\nEOF\n"),
        );
        let path = path_with(&bin);
        let env = [("PATH", path.as_str())];
        let before = tree(home.path());
        let output = run(
            home.path(),
            &["setup", "pi", "--telemetry", "--verify"],
            &env,
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "{transport:?}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{transport:?} wrote stdout");
        let text = stderr_of(&output);
        assert!(
            text.contains("the transport does not name the registered launch"),
            "{transport:?}: {text}"
        );
        assert_eq!(tree(home.path()), before, "{transport:?} verify wrote");
    }
}

#[test]
fn verify_checks_bare_pi_rows_and_source_identity_without_writing() {
    let bare_table = json!({
        "mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"]}},
    })
    .to_string();
    let bare_launch = format!("{EXE} stdio-bridge");
    let tools = ["acp_spawn", "acp_send", "acp_close", "acp_status"];
    let env = |home: &Path, servers: &[Value]| {
        let body = pi_servers_body(servers);
        let bin = write_fake(
            home,
            "pi",
            &format!("#!/bin/sh\ncat <<'EOF'\n{body}\nEOF\n"),
        );
        path_with(&bin)
    };

    // A matching bare row succeeds with the pi mcp list evidence.
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(home.path(), ".pi/agent", &bare_table);
    let path = env(
        home.path(),
        &[pi_row(
            "acporter",
            Some(&bare_launch),
            &destination.to_string_lossy(),
            &tools,
        )],
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "pi", "--verify"],
        &[("PATH", path.as_str())],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "pi",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "pi mcp list",
        })
    );
    assert_eq!(tree(home.path()), before, "pi verify wrote");

    // Duplicate rows are refused even when the first row is valid; a
    // missing or foreign bare transport is refused too.
    for (case, transport, duplicate, fragment) in [
        (
            "duplicate",
            Some(bare_launch.as_str()),
            true,
            "the effective acporter registration comes from pi mcp list",
        ),
        (
            "missing transport",
            None,
            false,
            "the transport does not name the registered launch",
        ),
        (
            "foreign transport",
            Some("/bin/other stdio-bridge"),
            false,
            "the transport does not name the registered launch",
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write_agent_fixture(home.path(), ".pi/agent", &bare_table);
        let row = pi_row(
            "acporter",
            transport,
            &destination.to_string_lossy(),
            &tools,
        );
        let mut servers = vec![row.clone()];
        if duplicate {
            servers.push(row);
        }
        let path = env(home.path(), &servers);
        let before = tree(home.path());
        let output = run(
            home.path(),
            &["setup", "pi", "--verify"],
            &[("PATH", path.as_str())],
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "{case}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{case} wrote stdout");
        let text = stderr_of(&output);
        assert!(text.contains(fragment), "{case}: {text}");
        assert_eq!(tree(home.path()), before, "{case} verify wrote");
    }

    // An alias of the configured file passes the regular-file identity
    // check, while a distinct file with identical content is refused.
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(home.path(), ".pi/agent", &bare_table);
    let alias = home.path().join("alias.json");
    std::os::unix::fs::symlink(&destination, &alias).expect("alias created");
    let path = env(
        home.path(),
        &[pi_row(
            "acporter",
            Some(&bare_launch),
            &alias.to_string_lossy(),
            &tools,
        )],
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "pi", "--verify"],
        &[("PATH", path.as_str())],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output)["evidence"],
        json!("pi mcp list"),
        "alias verify"
    );
    assert_eq!(tree(home.path()), before, "alias verify wrote");

    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(home.path(), ".pi/agent", &bare_table);
    let distinct = home.path().join("distinct.json");
    fs::write(&distinct, &bare_table).expect("distinct file written");
    let path = env(
        home.path(),
        &[pi_row(
            "acporter",
            Some(&bare_launch),
            &distinct.to_string_lossy(),
            &tools,
        )],
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "pi", "--verify"],
        &[("PATH", path.as_str())],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "distinct source wrote stdout");
    let text = stderr_of(&output);
    assert!(
        text.contains("the effective acporter registration comes from"),
        "{text}"
    );
    assert!(
        text.contains(distinct.to_str().expect("utf-8 distinct")),
        "{text}"
    );
    assert_eq!(tree(home.path()), before, "distinct source verify wrote");
}

#[test]
fn telemetry_verify_rejects_foreign_agy_readbacks_without_writing() {
    // The configuration holds the matching telemetry launch, yet the fake
    // `agy mcp list` output replaces the command, appends an argument, or
    // names the registration twice. Every shape refuses with the static
    // shadow message and writes nothing.
    let matching = format!("{EXE} telemetry-bridge");
    let row = |launch: &str| format!("acporter-telemetry  stdio  enabled  {launch}");
    for body in [
        row("/bin/other telemetry-bridge"),
        row(&format!("{matching} extra")),
        format!("{}\n{}", row(&matching), row(&matching)),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        write_agy_fixture(home.path(), &telemetry_table("acporter-telemetry"));
        let bin = write_fake(
            home.path(),
            "agy",
            &format!("#!/bin/sh\ncat <<'EOF'\n{body}\nEOF\n"),
        );
        let path = path_with(&bin);
        let env = [("PATH", path.as_str())];
        let before = tree(home.path());
        let output = run(
            home.path(),
            &["setup", "agy", "--telemetry", "--verify"],
            &env,
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "{body}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{body} wrote stdout");
        let text = stderr_of(&output);
        assert!(
            text.contains("the effective acporter-telemetry registration comes from"),
            "{body}: {text}"
        );
        assert_eq!(tree(home.path()), before, "{body} verify wrote");
    }
}

#[test]
fn telemetry_verify_reports_a_matching_registration_without_writing() {
    // The four hosts whose readback shells out get a fake native reader
    // naming the telemetry launch; omp reads the config file itself. The
    // bridge probe is the real `telemetry-bridge` in every case.
    let row = format!(
        "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter-telemetry\n    command: {EXE}\n    args:\n      - telemetry-bridge\n"
    );
    let agy_body = format!(
        "#!/bin/sh\ncat <<'EOF'\nacporter-telemetry  stdio  enabled  {EXE} telemetry-bridge\nEOF\n"
    );
    let dsh_body = format!("#!/bin/sh\ncat <<'EOF'\n{row}\nEOF\n");
    let codex_body = codex_telemetry_get_body();
    type Fake<'a> = &'a dyn Fn(&Path) -> (&'static str, String);
    for (host, args, write, fake, evidence) in [
        (
            "pi",
            vec!["setup", "pi", "--telemetry", "--verify"],
            &(move |home: &Path| {
                write_agent_fixture(home, ".pi/agent", &telemetry_table("acporter-telemetry"))
            }) as &dyn Fn(&Path) -> PathBuf,
            Some(
                &(move |home: &Path| {
                    let destination = home.join(".pi/agent/mcp.json");
                    let body = json!({
                        "servers": [{
                            "name": "acporter-telemetry",
                            "enabled": true,
                            "state": "connected",
                            "transport": format!("{EXE} telemetry-bridge"),
                            "source": destination.to_string_lossy(),
                            "tools": TELEMETRY_TOOLS,
                        }],
                    })
                    .to_string();
                    ("pi", format!("#!/bin/sh\ncat <<'EOF'\n{body}\nEOF\n"))
                }) as Fake<'_>,
            ),
            "pi mcp list",
        ),
        (
            "omp",
            vec!["setup", "omp", "--telemetry", "--verify"],
            &(move |home: &Path| {
                write_agent_fixture(home, ".omp/agent", &telemetry_table("acporter-telemetry"))
            }) as &dyn Fn(&Path) -> PathBuf,
            None,
            "config readback, bridge tools/list",
        ),
        (
            "agy",
            vec!["setup", "agy", "--telemetry", "--verify"],
            &(move |home: &Path| write_agy_fixture(home, &telemetry_table("acporter-telemetry")))
                as &dyn Fn(&Path) -> PathBuf,
            Some(&(move |_: &Path| ("agy", agy_body.clone())) as Fake),
            "agy mcp list, bridge tools/list",
        ),
        (
            "codex",
            vec!["setup", "codex", "--telemetry", "--verify"],
            &(move |home: &Path| {
                write_codex_fixture(
                    home,
                    &format!(
                        "[mcp_servers.acporter-telemetry]\ncommand = \"{EXE}\"\nargs = [\"telemetry-bridge\"]\ntool_timeout_sec = 1865\n"
                    ),
                )
            }) as &dyn Fn(&Path) -> PathBuf,
            Some(&(move |_: &Path| ("codex", codex_body.clone())) as Fake),
            "codex mcp get",
        ),
        (
            "dsh",
            vec![
                "setup",
                "dsh",
                "--profile",
                "acp",
                "--telemetry",
                "--verify",
            ],
            &(move |home: &Path| {
                let destination = prepare_dsh(home);
                fs::write(&destination, &row).expect("fixture written");
                destination
            }) as &dyn Fn(&Path) -> PathBuf,
            Some(&(move |_: &Path| ("dsh", dsh_body.clone())) as Fake),
            "dsh --dump-config, bridge tools/list",
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let destination = write(home.path());
        let mut owned_env: Vec<(String, String)> = Vec::new();
        if let Some(fake) = fake {
            let (program, body) = fake(home.path());
            let bin = write_fake(home.path(), program, &body);
            owned_env.push(("PATH".to_owned(), path_with(&bin)));
        }
        let env: Vec<(&str, &str)> = owned_env
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let before = tree(home.path());
        let output = run(home.path(), &args, &env);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{host}: {}",
            stderr_of(&output)
        );
        let mut report = json!({
            "host": host,
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": evidence,
        });
        if host == "dsh" {
            report["profile"] = json!("acp");
        }
        assert_eq!(json(&output), report, "{host}");
        assert_eq!(tree(home.path()), before, "{host} verify wrote");
        let repeat = run(home.path(), &args, &env);
        assert_eq!(
            repeat.status.code(),
            Some(0),
            "{host} repeat: {}",
            stderr_of(&repeat)
        );
        assert_eq!(repeat.stdout, output.stdout, "{host} verify differs");
    }

    // The droid readback runs from the safe directory; the connected user
    // row names the telemetry launch.
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_droid_fixture(
        home.path(),
        &json!({"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": EXE, "args": ["telemetry-bridge"], "disabled": false}}})
            .to_string(),
    );
    let connected_row = "acporter-telemetry  connected  user    stdio          3  2025-11-25";
    let bin = write_fake(home.path(), "droid", &droid_list_body(connected_row, false));
    let path = path_with(&bin);
    let env = [("PATH", path.as_str())];
    let before = tree(home.path());
    let output = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--telemetry", "--verify"],
        &env,
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "droid",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "droid mcp list, bridge tools/list",
        })
    );
    assert_eq!(tree(home.path()), before, "droid verify wrote");
    let repeat = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--telemetry", "--verify"],
        &env,
    );
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(repeat.stdout, output.stdout, "droid verify differs");

    // The selected profile stays bound: a default entry cannot hijack it.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".omp/agent",
        &telemetry_table("acporter-telemetry"),
    );
    let destination = write_agent_fixture(
        home.path(),
        ".omp/profiles/work/agent",
        &telemetry_table("acporter-telemetry"),
    );
    let output = run(
        home.path(),
        &[
            "setup",
            "omp",
            "--profile",
            "work",
            "--telemetry",
            "--verify",
        ],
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

    // The codex profile file holds the timeout over a base telemetry entry.
    let home = tempfile::tempdir().expect("temporary home");
    let codex_home = home.path().join(".codex");
    fs::create_dir_all(&codex_home).expect("codex home");
    fs::write(
        codex_home.join("config.toml"),
        format!(
            "[mcp_servers.acporter-telemetry]\ncommand = \"{EXE}\"\nargs = [\"telemetry-bridge\"]\n"
        ),
    )
    .expect("base written");
    let destination = codex_home.join("work.config.toml");
    fs::write(
        &destination,
        "[mcp_servers.acporter-telemetry]\ntool_timeout_sec = 1865\n",
    )
    .expect("profile written");
    let bin = write_fake(home.path(), "codex", &codex_telemetry_get_body());
    let path = path_with(&bin);
    let output = run(
        home.path(),
        &[
            "setup",
            "codex",
            "--profile",
            "work",
            "--telemetry",
            "--verify",
        ],
        &[
            ("CODEX_HOME", codex_home.to_str().expect("utf-8 home")),
            ("PATH", path.as_str()),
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

    // The acp profile stays bound while another profile holds the row too.
    let home = tempfile::tempdir().expect("temporary home");
    let row = format!(
        "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter-telemetry\n    command: {EXE}\n    args:\n      - telemetry-bridge\n"
    );
    let destination = prepare_dsh(home.path());
    fs::write(&destination, &row).expect("fixture written");
    let work = home.path().join(".dsh/profiles/work");
    fs::create_dir_all(&work).expect("work profile directory");
    fs::write(work.join("package.json"), "{}").expect("work profile marker");
    fs::write(work.join("cordis.patch.yml"), &row).expect("work patch written");
    let bin = write_fake(
        home.path(),
        "dsh",
        &format!("#!/bin/sh\ncat <<'EOF'\n{row}\nEOF\n"),
    );
    let path = path_with(&bin);
    let output = run(
        home.path(),
        &[
            "setup",
            "dsh",
            "--profile",
            "acp",
            "--telemetry",
            "--verify",
        ],
        &[("PATH", path.as_str())],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "dsh",
            "profile": "acp",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "dsh --dump-config, bridge tools/list",
        })
    );
}

#[test]
fn droid_verify_rechecks_the_effective_launch_after_readback() {
    for shadow in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let destination = write_droid_fixture(home.path(), &droid_registration(&[]));
        let changed = if shadow {
            cwd.path().join(".factory/mcp.json")
        } else {
            destination
        };
        fs::create_dir_all(changed.parent().unwrap()).unwrap();
        let replacement = if shadow {
            droid_registration(&[])
        } else {
            droid_registration(&[("args", json!(["telemetry-bridge"]))])
        };
        let body = format!(
            "#!/bin/sh\nprintf '%s' \"$ACP_REWRITE\" > \"$ACP_CHANGED\"\n{}",
            droid_list_body(DROID_CONNECTED_ROW, false)
        );
        let bin = write_fake(home.path(), "droid", &body);
        let output = run_from(
            cwd.path(),
            home.path(),
            &["setup", "droid", "--verify"],
            &[
                ("PATH", &path_with(&bin)),
                ("ACP_CHANGED", changed.to_str().unwrap()),
                ("ACP_REWRITE", &replacement),
            ],
        );
        assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
        assert!(output.stdout.is_empty());
        assert!(stderr_of(&output).contains(changed.to_str().unwrap()));
        assert_eq!(fs::read_to_string(changed).unwrap(), replacement);
    }
}

#[test]
fn telemetry_verify_refuses_a_config_changed_during_the_droid_readback() {
    // The destination holds the matching telemetry launch and the native
    // row is connected, yet the fake droid rewrites the user file to the
    // session bridge while verify is reading it. The re-read after the
    // native readback refuses, reports the destination, and keeps the
    // intervening edit.
    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_droid_fixture(
        home.path(),
        &json!({"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": EXE, "args": ["telemetry-bridge"], "disabled": false}}})
            .to_string(),
    );
    let rewritten = json!({"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": EXE, "args": ["stdio-bridge"], "disabled": false}}})
        .to_string();
    let connected_row = "acporter-telemetry  connected  user    stdio          3  2025-11-25";
    let body = format!(
        "#!/bin/sh\nmkdir -p \"$HOME/.factory\"\nprintf '%s\\n' \"$ACP_REWRITE\" > \"$HOME/.factory/mcp.json\"\ncat <<'EOF'\nConnecting to configured MCP servers to check status...\nSERVER    STATUS     SOURCE  TRANSPORT  TOOLS  PROTOCOL\n{connected_row}\nEOF\n"
    );
    let bin = write_fake(home.path(), "droid", &body);
    let path = path_with(&bin);
    let output = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--telemetry", "--verify"],
        &[("PATH", path.as_str()), ("ACP_REWRITE", rewritten.as_str())],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "verify wrote stdout");
    let text = stderr_of(&output);
    assert!(
        text.contains("changed during setup; the intervening edit was kept"),
        "{text}"
    );
    assert!(
        text.contains(destination.to_str().expect("utf-8 destination")),
        "{text}"
    );
    let kept = fs::read_to_string(&destination).expect("rewritten destination");
    assert_eq!(
        kept,
        format!("{rewritten}\n"),
        "the intervening edit was lost"
    );
}

#[test]
fn telemetry_verify_refuses_a_source_changed_during_the_droid_readback() {
    // The user file keeps its bytes, yet the fake droid plants a project
    // layer that droid applies while verify is reading it. The
    // re-classification after the native readback refuses with the
    // project file, and the destination is untouched.
    let root = tempfile::tempdir().expect("temporary root");
    let home = tempfile::tempdir().expect("temporary home");
    let cwd = root.path().join("proj/sub");
    fs::create_dir_all(&cwd).expect("working directory");
    let destination = write_droid_fixture(
        home.path(),
        &json!({"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": EXE, "args": ["telemetry-bridge"], "disabled": false}}})
            .to_string(),
    );
    let layer_dir = cwd.join(".factory");
    let layer = json!({"mcpServers": {"acporter-telemetry": {"type": "stdio", "command": EXE, "args": ["telemetry-bridge"], "disabled": false}}})
        .to_string();
    let connected_row = "acporter-telemetry  connected  user    stdio          3  2025-11-25";
    let body = format!(
        "#!/bin/sh\nmkdir -p \"$ACP_LAYER_DIR\"\nprintf '%s\\n' \"$ACP_LAYER\" > \"$ACP_LAYER_DIR/mcp.json\"\ncat <<'EOF'\nConnecting to configured MCP servers to check status...\nSERVER    STATUS     SOURCE  TRANSPORT  TOOLS  PROTOCOL\n{connected_row}\nEOF\n"
    );
    let bin = write_fake(home.path(), "droid", &body);
    let path = path_with(&bin);
    let output = run_from(
        &cwd,
        home.path(),
        &["setup", "droid", "--telemetry", "--verify"],
        &[
            ("PATH", path.as_str()),
            ("ACP_LAYER", layer.as_str()),
            (
                "ACP_LAYER_DIR",
                layer_dir.to_str().expect("utf-8 layer directory"),
            ),
        ],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "verify wrote stdout");
    let text = stderr_of(&output);
    assert!(
        text.contains("the effective acporter-telemetry registration comes from"),
        "{text}"
    );
    assert!(
        text.contains(layer_dir.join("mcp.json").to_str().expect("utf-8 layer")),
        "{text}"
    );
    let kept = fs::read_to_string(&destination).expect("destination");
    assert!(
        kept.contains("telemetry-bridge"),
        "the destination was altered"
    );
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
    write_codex_fixture(home.path(), "[mcp_servers.acporter");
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
fn droid_verify_reports_the_registration_without_writing() {
    fn expect_refusal(
        name: &str,
        cwd: &Path,
        home: &Path,
        env: &[(&str, &str)],
        named: Option<&Path>,
        fragments: &[&str],
        before: &Tree,
    ) {
        let output = run_from(cwd, home, &["setup", "droid", "--verify"], env);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{name}: {}",
            stderr_of(&output)
        );
        assert_eq!(output.stdout, b"", "{name} wrote stdout");
        let text = stderr_of(&output);
        assert!(
            text.starts_with("acporter: setup droid: "),
            "{name}: {text}"
        );
        for fragment in fragments {
            assert!(text.contains(fragment), "{name}: {text}");
        }
        if let Some(named) = named {
            assert!(
                text.contains(named.to_str().expect("utf-8 path")),
                "{name}: {text}"
            );
        }
        assert_eq!(&tree(home), before, "{name} verify wrote");
    }

    let absent_home = tempfile::tempdir().expect("temporary home");
    let destination = absent_home.path().join(".factory/mcp.json");
    let before = tree(absent_home.path());
    expect_refusal(
        "absent",
        absent_home.path(),
        absent_home.path(),
        &[],
        Some(&destination),
        &["does not register acporter"],
        &before,
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_droid_fixture(home.path(), &droid_registration(&[]));
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let log = home.path().join("fake-droid.log");
    let before_stat = stat(&destination);
    let env = [
        ("PATH", path.as_str()),
        ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
    ];
    let output = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &env,
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "droid",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "droid mcp list, bridge tools/list",
        })
    );
    assert_eq!(stat(&destination), before_stat, "verify wrote the file");
    let recorded = fs::read_to_string(&log).expect("the fake recorded its run");
    assert!(
        recorded.lines().any(|line| line == "cwd=/"),
        "the readback left the safe directory: {recorded}"
    );
    let repeat = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &env,
    );
    assert_eq!(repeat.status.code(), Some(0), "{}", stderr_of(&repeat));
    assert_eq!(repeat.stdout, output.stdout, "the second verify differs");

    for (name, fixture, fake, fragments, named_under_cwd) in [
        (
            "mismatch",
            droid_registration(&[("command", json!("/bin/other"))]),
            droid_list_body(DROID_CONNECTED_ROW, true),
            vec!["already registers acporter with a different command"],
            false,
        ),
        (
            "disabled",
            droid_registration(&[("disabled", json!(true))]),
            String::new(),
            vec!["disables acporter"],
            false,
        ),
        (
            "invalid json",
            "{ this is not json".to_owned(),
            String::new(),
            vec!["not a JSON object"],
            false,
        ),
        (
            "missing row",
            droid_registration(&[]),
            droid_list_body(
                "other      failed    project  stdio          \u{2014}  \u{2014}",
                false,
            ),
            vec![
                "did not report a working acporter registration",
                "(the effective acporter registration comes from droid mcp list)",
            ],
            false,
        ),
        (
            "nonzero exit",
            droid_registration(&[]),
            "#!/bin/sh\nexit 3\n".to_owned(),
            vec!["(exit 3)"],
            false,
        ),
        (
            "wrong state",
            droid_registration(&[]),
            droid_list_body(
                "acporter  failed  user    stdio          \u{2014}  \u{2014}",
                false,
            ),
            vec!["(the acporter row is not connected)"],
            false,
        ),
        (
            "state prefix",
            droid_registration(&[]),
            droid_list_body(
                "acporter  connected-x  user    stdio          \u{2014}  \u{2014}",
                false,
            ),
            vec!["(the acporter row is not connected)"],
            false,
        ),
        (
            "unexpected source",
            droid_registration(&[]),
            droid_list_body(
                "acporter  connected  project  stdio          4  2025-11-25",
                false,
            ),
            vec!["(the effective acporter registration comes from droid mcp list)"],
            false,
        ),
        (
            "host missing",
            droid_registration(&[]),
            String::new(),
            vec!["droid is not on PATH"],
            false,
        ),
        (
            "project shadow",
            droid_registration(&[]),
            droid_list_body(DROID_CONNECTED_ROW, true),
            vec!["already registers acporter with a different command"],
            true,
        ),
        (
            "project match",
            droid_registration(&[]),
            droid_list_body(DROID_CONNECTED_ROW, true),
            vec!["the effective acporter registration comes from"],
            true,
        ),
        (
            "project invalid",
            droid_registration(&[]),
            droid_list_body(DROID_CONNECTED_ROW, true),
            vec!["not a JSON object"],
            true,
        ),
    ] {
        let home = tempfile::tempdir().expect("temporary home");
        let project_dir = named_under_cwd.then(|| tempfile::tempdir().expect("temporary cwd"));
        let cwd: &Path = project_dir
            .as_ref()
            .map(|dir| dir.path())
            .unwrap_or(home.path());
        let named = project_dir.as_ref().map(|dir| match name {
            "project shadow" => write_droid_file(
                &dir.path().join(".factory/mcp.json"),
                &droid_registration(&[("command", json!("/bin/other"))]),
            ),
            "project match" => write_droid_file(
                &dir.path().join(".factory/mcp.json"),
                &droid_registration(&[]),
            ),
            _ => write_droid_file(&dir.path().join(".factory/mcp.json"), "{oops"),
        });
        write_droid_fixture(home.path(), &fixture);
        let bin = (!fake.is_empty()).then(|| write_fake(home.path(), "droid", &fake));
        let path = bin.as_ref().map(|bin| path_with(bin));
        let log = home.path().join("fake-droid.log");
        let mut env: Vec<(&str, &str)> = Vec::new();
        if let Some(path) = path.as_deref() {
            env.push(("PATH", path));
            env.push(("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")));
        } else if name == "host missing" {
            env.push(("PATH", "/nonexistent"));
        }
        let before = tree(home.path());
        expect_refusal(
            name,
            cwd,
            home.path(),
            &env,
            named.as_deref(),
            &fragments,
            &before,
        );
        if name == "mismatch" || name.starts_with("project") {
            assert!(!log.exists(), "{name}: the readback ran before the refusal");
        }
    }

    let home = tempfile::tempdir().expect("temporary home");
    let cwd = tempfile::tempdir().expect("temporary cwd");
    let destination = write_droid_fixture(home.path(), &droid_registration(&[]));
    write_droid_file(
        &cwd.path().join(".factory/mcp.json"),
        r#"{"mcpServers": {"other": {"command": "/bin/other", "args": ["stdio-bridge"]}}}"#,
    );
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let log = home.path().join("fake-droid.log");
    let output = run_from(
        cwd.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &[
            ("PATH", path.as_str()),
            ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output)["destination"],
        json!(destination.to_string_lossy().into_owned()),
        "an unrelated project server moved the registration"
    );
    let recorded = fs::read_to_string(&log).expect("the fake recorded its run");
    assert!(
        recorded.lines().any(|line| line == "cwd=/"),
        "a project layer could run: {recorded}"
    );

    let home = tempfile::tempdir().expect("temporary home");
    let base = tempfile::tempdir().expect("temporary base");
    let destination = write_droid_fixture(home.path(), &droid_registration(&[]));
    write_droid_file(
        &base.path().join("proj/.factory/mcp.json"),
        &droid_registration(&[("command", json!("/bin/other"))]),
    );
    let cwd = base.path().join("proj/sub");
    fs::create_dir_all(&cwd).expect("working directory");
    fs::create_dir(cwd.join(".git")).expect("fixture repository boundary");
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let log = home.path().join("fake-droid.log");
    let output = run_from(
        &cwd,
        home.path(),
        &["setup", "droid", "--verify"],
        &[
            ("PATH", path.as_str()),
            ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output)["destination"],
        json!(destination.to_string_lossy().into_owned()),
        "a layer above the fixture repository applied"
    );

    let home = tempfile::tempdir().expect("temporary home");
    let cwd = tempfile::tempdir().expect("temporary cwd");
    let destination = write_droid_file(
        &cwd.path().join("rel/x/.factory/mcp.json"),
        &droid_registration(&[]),
    );
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let log = home.path().join("fake-droid.log");
    let output = run_from(
        cwd.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &[
            ("FACTORY_HOME_OVERRIDE", "rel/x"),
            ("PATH", path.as_str()),
            ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output)["destination"],
        json!(destination.to_string_lossy().into_owned()),
        "the relative override resolved elsewhere"
    );
    let recorded = fs::read_to_string(&log).expect("the fake recorded its run");
    assert!(
        recorded.lines().any(|line| line == "cwd=/"),
        "the readback kept the caller directory: {recorded}"
    );
    let absolute = cwd.path().join("rel/x");
    assert!(
        recorded
            .lines()
            .any(|line| line == format!("override={}", absolute.display())),
        "the readback did not carry the resolved override: {recorded}"
    );

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_droid_file(
        &home.path().join("alt-factory/.factory/mcp.json"),
        &droid_registration(&[]),
    );
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let output = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &[
            (
                "FACTORY_HOME_OVERRIDE",
                home.path()
                    .join("alt-factory")
                    .to_str()
                    .expect("utf-8 home"),
            ),
            ("PATH", path.as_str()),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "droid",
            "destination": destination.to_string_lossy(),
            "status": "registered",
            "evidence": "droid mcp list, bridge tools/list",
        })
    );
}

#[test]
fn droid_readback_alone_runs_in_the_c_locale() {
    let logs = tempfile::tempdir().expect("temporary logs");

    let home = tempfile::tempdir().expect("temporary home");
    write_droid_fixture(home.path(), &droid_registration(&[]));
    let bin = write_fake(
        home.path(),
        "droid",
        &droid_list_body(DROID_CONNECTED_ROW, true),
    );
    let path = path_with(&bin);
    let log = logs.path().join("droid.log");
    let output = run_from(
        home.path(),
        home.path(),
        &["setup", "droid", "--verify"],
        &[
            ("PATH", path.as_str()),
            ("LC_ALL", "xx_XX.UTF-8"),
            ("LANG", "yy_YY.UTF-8"),
            ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let recorded = fs::read_to_string(&log).expect("the fake recorded its run");
    let lines: Vec<&str> = recorded.lines().collect();
    assert!(
        lines.contains(&"C|C|mcp list"),
        "the readback kept the caller locale: {recorded}"
    );
    assert!(
        lines.contains(&"cwd=/"),
        "the readback kept the caller directory: {recorded}"
    );
    assert!(
        lines.contains(&"override="),
        "the readback invented a FACTORY_HOME_OVERRIDE: {recorded}"
    );

    let home = tempfile::tempdir().expect("temporary home");
    write_codex_fixture(
        home.path(),
        &format!(
            "[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\ntool_timeout_sec = 1865\n"
        ),
    );
    let codex_body = format!(
        "#!/bin/sh\nif [ -n \"$ACP_FAKE_LOG\" ]; then printf '%s|%s|%s\\n' \"$LC_ALL\" \"$LANG\" \"$*\" >> \"$ACP_FAKE_LOG\"; fi\n{}",
        codex_get_body(Some("1865"), None).trim_start_matches("#!/bin/sh\n")
    );
    let bin = write_fake(home.path(), "codex", &codex_body);
    let path = path_with(&bin);
    let log = logs.path().join("codex.log");
    let output = run(
        home.path(),
        &["setup", "codex", "--verify"],
        &[
            ("PATH", path.as_str()),
            ("LC_ALL", "xx_XX.UTF-8"),
            ("LANG", "yy_YY.UTF-8"),
            ("ACP_FAKE_LOG", log.to_str().expect("utf-8 log")),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let recorded = fs::read_to_string(&log).expect("the fake recorded its run");
    assert!(
        recorded
            .lines()
            .any(|line| line == "xx_XX.UTF-8|yy_YY.UTF-8|mcp get acporter --json"),
        "codex lost the caller locale: {recorded}"
    );
}

#[test]
#[ignore]
fn droid_readback_is_bounded_by_its_deadline() {
    let home = tempfile::tempdir().expect("temporary home");
    write_droid_fixture(home.path(), &droid_registration(&[]));
    let bin = write_fake(home.path(), "droid", "#!/bin/sh\nsleep 300\n");
    let runtime = home.path().join("run");
    fs::create_dir_all(&runtime).expect("runtime directory");
    let mut child = Command::new(EXE)
        .args(["setup", "droid", "--verify"])
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", path_with(&bin))
        .env("LANG", "C")
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_STATE_HOME", home.path().join("state"))
        .current_dir(home.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("acporter runs");
    let started = Instant::now();
    let mut code = None;
    while started.elapsed() < Duration::from_secs(150) {
        match child.try_wait().expect("the child waits") {
            Some(status) => {
                code = status.code();
                break;
            }
            None => thread::sleep(Duration::from_secs(1)),
        }
    }
    let Some(code) = code else {
        let _ = child.kill();
        let _ = child.wait();
        panic!("the verify did not fail within 150 seconds");
    };
    let elapsed = started.elapsed();
    assert_eq!(code, 1, "the verify passed its 120 second readback");
    assert!(
        elapsed >= Duration::from_secs(120),
        "the readback ended early after {elapsed:?}"
    );
    let mut stderr = String::new();
    let mut pipe = child.stderr.take().expect("stderr is piped");
    pipe.read_to_string(&mut stderr).expect("stderr reads");
    drop(pipe);
    let _ = child.wait();
    assert!(stderr.contains("(timeout)"), "stderr: {stderr}");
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
        let bin = write_fake(home.path(), "codex", &codex_get_body(timeout, Some("null")));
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
        let bin = write_fake(home.path(), "codex", &body);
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
    let bin = write_fake(
        home.path(),
        "codex",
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
    let bin = write_fake(
        home.path(),
        "codex",
        &codex_get_body(Some("1865"), Some("null")),
    );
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
fn codex_verify_guards_inherited_profile_source_bytes() {
    fn fixture(home: &Path) -> (PathBuf, PathBuf) {
        let base = write_codex_fixture(
            home,
            &format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n"),
        );
        let work = home.join(".codex/work.config.toml");
        fs::write(&work, "[mcp_servers.acporter]\ntool_timeout_sec = 1865\n")
            .expect("profile written");
        (base, work)
    }
    let args = ["setup", "codex", "--profile", "work", "--verify"];
    let get = codex_get_body(Some("1865"), Some("null"));

    let home = tempfile::tempdir().expect("temporary home");
    let (_, work) = fixture(home.path());
    let bin = write_fake(home.path(), "codex", &get);
    let path = path_with(&bin);
    let before = tree(home.path());
    let output = run(home.path(), &args, &[("PATH", path.as_str())]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "codex",
            "profile": "work",
            "destination": work.to_string_lossy(),
            "status": "registered",
            "evidence": "codex mcp get",
        })
    );
    assert_eq!(tree(home.path()), before, "verify wrote");

    let home = tempfile::tempdir().expect("temporary home");
    let (base, work) = fixture(home.path());
    let base_before = fs::read(&base).expect("base read");
    let work_before = fs::read(&work).expect("profile read");
    let body = format!(
        "#!/bin/sh\nprintf '\\n# drift\\n' >> \"$ACP_INHERITED\"\n{}",
        get.trim_start_matches("#!/bin/sh\n")
    );
    let bin = write_fake(home.path(), "codex", &body);
    let path = path_with(&bin);
    let output = run(
        home.path(),
        &args,
        &[
            ("PATH", path.as_str()),
            (
                "ACP_INHERITED",
                base.to_str().expect("utf-8 inherited source"),
            ),
        ],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "drift verify wrote stdout");
    let text = stderr_of(&output);
    assert!(text.starts_with("acporter: setup codex: "), "{text}");
    assert!(
        text.contains("changed during setup; the intervening edit was kept"),
        "{text}"
    );
    assert!(
        text.contains(base.to_str().expect("utf-8 inherited source")),
        "{text}"
    );
    let mut expected = base_before;
    expected.extend_from_slice(b"\n# drift\n");
    assert_eq!(fs::read(&base).expect("inherited source"), expected);
    assert_eq!(fs::read(&work).expect("profile file"), work_before);

    let home = tempfile::tempdir().expect("temporary home");
    let (base, work) = fixture(home.path());
    let work_before = fs::read(&work).expect("profile read");
    let body = format!(
        "#!/bin/sh\nrm -f \"$ACP_INHERITED\"\n{}",
        get.trim_start_matches("#!/bin/sh\n")
    );
    let bin = write_fake(home.path(), "codex", &body);
    let path = path_with(&bin);
    let output = run(
        home.path(),
        &args,
        &[
            ("PATH", path.as_str()),
            (
                "ACP_INHERITED",
                base.to_str().expect("utf-8 inherited source"),
            ),
        ],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "missing source verify wrote stdout");
    let text = stderr_of(&output);
    assert!(
        text.contains("changed during setup; the intervening edit was kept"),
        "{text}"
    );
    assert!(
        text.contains(base.to_str().expect("utf-8 inherited source")),
        "{text}"
    );
    assert!(!base.exists(), "the inherited source was recreated");
    assert_eq!(fs::read(&work).expect("profile file"), work_before);

    let home = tempfile::tempdir().expect("temporary home");
    let base = write_codex_fixture(
        home.path(),
        &format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n"),
    );
    let work = home.path().join(".codex/work.config.toml");
    fs::write(
        &work,
        "[mcp_servers.acporter]\nurl = \"http://example.test/mcp\"\n",
    )
    .expect("profile written");
    let before = tree(home.path());
    let output = run(home.path(), &args, &[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "url conflict verify wrote stdout");
    let text = stderr_of(&output);
    assert!(text.starts_with("acporter: setup codex: "), "{text}");
    assert!(
        text.contains("already registers acporter with a different command"),
        "{text}"
    );
    assert!(
        text.contains(work.to_str().expect("utf-8 profile destination")),
        "{text}"
    );
    assert!(!text.contains(base.to_str().expect("utf-8 base")), "{text}");
    assert_eq!(tree(home.path()), before, "url conflict verify wrote");
}

#[test]
fn codex_verify_guards_base_owned_args() {
    fn fixture(home: &Path) -> (PathBuf, PathBuf) {
        let base = write_codex_fixture(home, "[mcp_servers.acporter]\nargs = [\"stdio-bridge\"]\n");
        let work = home.join(".codex/work.config.toml");
        fs::write(
            &work,
            format!("[mcp_servers.acporter]\ncommand = \"{EXE}\"\ntool_timeout_sec = 1865\n"),
        )
        .expect("profile written");
        (base, work)
    }
    let args = ["setup", "codex", "--profile", "work", "--verify"];
    let get = codex_get_body(Some("1865"), Some("null"));

    let home = tempfile::tempdir().expect("temporary home");
    let (_, work) = fixture(home.path());
    let bin = write_fake(home.path(), "codex", &get);
    let path = path_with(&bin);
    let before = tree(home.path());
    let output = run(home.path(), &args, &[("PATH", path.as_str())]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "codex",
            "profile": "work",
            "destination": work.to_string_lossy(),
            "status": "registered",
            "evidence": "codex mcp get",
        })
    );
    assert_eq!(tree(home.path()), before, "verify wrote");

    let get_body = get.trim_start_matches("#!/bin/sh\n").trim_end();
    let profile_drifted =
        "[mcp_servers.acporter]\ncommand = \"/different/acporter\"\ntool_timeout_sec = 1865\n";
    for changed_is_base in [true, false] {
        let home = tempfile::tempdir().expect("temporary home");
        let (base, work) = fixture(home.path());
        let base_before = fs::read(&base).expect("base read");
        let work_before = fs::read(&work).expect("profile read");
        let (body, changed, unchanged, expected_changed, expected_unchanged) = if changed_is_base {
            let body = format!(
                "#!/bin/sh\nout=$({get_body})\nprintf '\\n# drift\\n' >> \"$ACP_CHANGED\"\nprintf '%s\\n' \"$out\"\n"
            );
            let mut expected = base_before.clone();
            expected.extend_from_slice(b"\n# drift\n");
            (body, &base, &work, expected, work_before)
        } else {
            let body = format!(
                "#!/bin/sh\nout=$({get_body})\nprintf '%s' '{profile_drifted}' > \"$ACP_CHANGED\"\nprintf '%s\\n' \"$out\"\n"
            );
            (
                body,
                &work,
                &base,
                profile_drifted.as_bytes().to_vec(),
                base_before,
            )
        };
        let bin = write_fake(home.path(), "codex", &body);
        let path = path_with(&bin);
        let output = run(
            home.path(),
            &args,
            &[
                ("PATH", path.as_str()),
                (
                    "ACP_CHANGED",
                    changed.to_str().expect("utf-8 changed fixture"),
                ),
            ],
        );
        assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
        assert_eq!(output.stdout, b"", "drift verify wrote stdout");
        let text = stderr_of(&output);
        assert!(text.starts_with("acporter: setup codex: "), "{text}");
        assert!(
            text.contains("changed during setup; the intervening edit was kept"),
            "{text}"
        );
        assert!(
            text.contains(changed.to_str().expect("utf-8 changed fixture")),
            "{text}"
        );
        assert!(
            !text.contains(unchanged.to_str().expect("utf-8 unchanged fixture")),
            "{text}"
        );
        assert_eq!(
            fs::read(changed).expect("changed fixture"),
            expected_changed
        );
        assert_eq!(
            fs::read(unchanged).expect("unchanged fixture"),
            expected_unchanged
        );
    }
}

#[test]
fn codex_verify_guards_base_owned_timeout() {
    fn fixture(home: &Path, profile_timeout: bool) -> (PathBuf, PathBuf) {
        let base = write_codex_fixture(home, "[mcp_servers.acporter]\ntool_timeout_sec = 1865\n");
        let work = home.join(".codex/work.config.toml");
        let timeout = if profile_timeout {
            "tool_timeout_sec = 1865\n"
        } else {
            ""
        };
        fs::write(
            &work,
            format!(
                "[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n{timeout}"
            ),
        )
        .expect("profile written");
        (base, work)
    }
    let args = ["setup", "codex", "--profile", "work", "--verify"];
    let get = codex_get_body(Some("1865"), Some("null"));

    let home = tempfile::tempdir().expect("temporary home");
    let (base, work) = fixture(home.path(), true);
    fs::remove_file(&base).expect("base removed");
    assert!(!base.exists());
    let bin = write_fake(home.path(), "codex", &get);
    let path = path_with(&bin);
    let before = tree(home.path());
    let output = run(home.path(), &args, &[("PATH", path.as_str())]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert_eq!(
        json(&output),
        json!({
            "host": "codex",
            "profile": "work",
            "destination": work.to_string_lossy(),
            "status": "registered",
            "evidence": "codex mcp get",
        })
    );
    assert_eq!(tree(home.path()), before, "verify wrote");
    assert!(!base.exists(), "verify created base");

    let get_body = get.trim_start_matches("#!/bin/sh\n").trim_end();
    let drifted_base = "[mcp_servers.acporter]\ntool_timeout_sec = 1800\n";
    for base_present in [true, false] {
        let home = tempfile::tempdir().expect("temporary home");
        let (base, work) = fixture(home.path(), !base_present);
        if !base_present {
            fs::remove_file(&base).expect("base removed");
        }
        let work_before = fs::read(&work).expect("profile read");
        let body = format!(
            "#!/bin/sh\nout=$({get_body})\nprintf '%s' '{drifted_base}' > \"$ACP_BASE\"\nprintf '%s\\n' \"$out\"\n"
        );
        let bin = write_fake(home.path(), "codex", &body);
        let path = path_with(&bin);
        let output = run(
            home.path(),
            &args,
            &[
                ("PATH", path.as_str()),
                ("ACP_BASE", base.to_str().expect("utf-8 base fixture")),
            ],
        );
        assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
        assert_eq!(output.stdout, b"", "drift verify wrote stdout");
        let text = stderr_of(&output);
        assert!(text.starts_with("acporter: setup codex: "), "{text}");
        assert!(
            text.contains("changed during setup; the intervening edit was kept"),
            "{text}"
        );
        assert!(
            text.contains(base.to_str().expect("utf-8 base fixture")),
            "{text}"
        );
        assert_eq!(
            fs::read(&base).expect("base fixture"),
            drifted_base.as_bytes()
        );
        assert_eq!(fs::read(&work).expect("profile fixture"), work_before);
    }
}

/// Bootstraps the dsh `acp` profile with the real dsh, the way the
/// matrix does before any registration.
fn bootstrap_dsh(home: &Path) {
    let dsh_home = home.join(".dsh");
    let dump = Command::new("dsh")
        .args(["--profile", "acp", "--dump-config"])
        .env("HOME", home)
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

/// Applies the printed fleet registration of `host` in `home` and returns
/// the destination. omp and droid merge the printed JSON member; dsh
/// writes the printed patch row; the rest run the printed native command.
fn apply_fleet_instruction(host: &str, home: &Path, instruction: &Output) -> PathBuf {
    let stdout = String::from_utf8_lossy(&instruction.stdout).into_owned();
    match host {
        "omp" | "droid" => {
            let member = block(&stdout, "json");
            let dir = if host == "omp" {
                home.join(".omp/agent")
            } else {
                home.join(".factory")
            };
            fs::create_dir_all(&dir).expect("agent directory");
            let path = dir.join("mcp.json");
            fs::write(&path, format!("{{\"mcpServers\": {{\n{member}\n}}}}\n"))
                .expect("member written");
            path
        }
        "dsh" => {
            let row = block(&stdout, "yaml");
            let path = home.join(".dsh/profiles/acp/cordis.patch.yml");
            fs::write(&path, row).expect("dsh patch written");
            path
        }
        _ => {
            let line = block(&stdout, "sh");
            let mut parts = line.split_whitespace();
            let program = parts.next().expect("the register program");
            let mut command = Command::new(program);
            command.args(parts);
            base_env(&mut command, home);
            let applied = command.output().expect("the native mcp add runs");
            assert_eq!(
                applied.status.code(),
                Some(0),
                "{host} mcp add: {}",
                String::from_utf8_lossy(&applied.stderr)
            );
            match host {
                "agy" => home.join(".gemini/config/mcp_config.json"),
                "codex" => home.join(".codex/config.toml"),
                "pi" => home.join(".pi/agent/mcp.json"),
                other => unreachable!("{other}"),
            }
        }
    }
}

/// The Codex timeout the printed instruction demands, applied to the
/// entry `codex mcp add` just wrote.
fn patch_codex_timeout(destination: &Path) {
    let text = fs::read_to_string(destination).expect("codex config written");
    let updated = text.replacen(
        "[mcp_servers.acporter]",
        "[mcp_servers.acporter]\ntool_timeout_sec = 1865",
        1,
    );
    assert_ne!(text, updated, "codex mcp add wrote no acporter entry");
    fs::write(destination, updated).expect("codex timeout written");
}

#[test]
#[ignore]
fn fleet_verify_reports_the_registration_without_writing() {
    for host in ["pi", "codex", "omp", "dsh", "agy", "droid"] {
        let version = require(host);
        let home = tempfile::tempdir().expect("temporary home");
        if host == "dsh" {
            bootstrap_dsh(home.path());
        }
        let runtime_dir = support::private_dir();
        let mut daemon = support::Daemon::launch_with_config(
            &[],
            &[],
            &[],
            &[],
            Some(runtime_dir.path()),
            "\n[fleets.review]\ndescription = \"Review fleet\"\n",
        );
        daemon.await_ready();
        let runtime = daemon.runtime.to_str().expect("utf-8 runtime").to_owned();
        let profile: &[&str] = if host == "dsh" {
            &["--profile", "acp"]
        } else {
            &[]
        };
        let mut args: Vec<&str> = vec!["setup", host];
        args.extend_from_slice(profile);
        args.extend(["--fleet", "review"]);
        let instruction = run(home.path(), &args, &[]);
        assert_eq!(
            instruction.status.code(),
            Some(0),
            "{host}: {}",
            stderr_of(&instruction)
        );
        let destination = apply_fleet_instruction(host, home.path(), &instruction);
        if host == "codex" {
            patch_codex_timeout(&destination);
        }
        let before = stat(&destination);
        let mut verify_args: Vec<&str> = vec!["setup", host, "--verify"];
        verify_args.extend_from_slice(profile);
        verify_args.extend(["--fleet", "review"]);
        let env = [("XDG_RUNTIME_DIR", runtime.as_str())];
        let verified = run(home.path(), &verify_args, &env);
        assert_eq!(
            verified.status.code(),
            Some(0),
            "{host} verify: {}",
            stderr_of(&verified)
        );
        let report = json(&verified);
        assert_eq!(report["status"], "registered", "{host}");
        assert_eq!(report["host"], json!(host), "{host}");
        assert_eq!(report["fleet"], "review", "{host}");
        if host == "dsh" {
            assert_eq!(report["profile"], "acp", "{host}");
        }
        assert_eq!(
            report["destination"],
            json!(destination.to_string_lossy()),
            "{host}"
        );
        let evidence = report["evidence"].as_str().expect("evidence").to_owned();
        assert_eq!(
            evidence,
            match host {
                "pi" => "pi mcp list",
                "codex" => "codex mcp get",
                "omp" => "config readback, bridge tools/list",
                "dsh" => "dsh --dump-config, bridge tools/list",
                "agy" => "agy mcp list, bridge tools/list",
                "droid" => "droid mcp list, bridge tools/list",
                _ => unreachable!(),
            },
            "{host}"
        );
        assert_eq!(stat(&destination), before, "{host} verify wrote");
        let repeat = run(home.path(), &verify_args, &env);
        assert_eq!(
            repeat.status.code(),
            Some(0),
            "{host} repeat: {}",
            stderr_of(&repeat)
        );
        assert_eq!(repeat.stdout, verified.stdout, "{host} verify differs");
        println!(
            "SETUP_RECORD | {host} fleet review | {version} | {} | registered | {evidence}",
            destination.display()
        );
    }
}

#[test]
#[ignore]
fn fleet_verify_refuses_without_writing() {
    // An unknown fleet against a live fleet-capable daemon.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".omp/agent",
        &json_fixture_args(&["stdio-bridge", "--fleet", "nope"]),
    );
    let runtime_dir = support::private_dir();
    let mut daemon =
        support::Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime_dir.path()), "");
    daemon.await_ready();
    let runtime = daemon.runtime.to_str().expect("utf-8 runtime").to_owned();
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "omp", "--verify", "--fleet", "nope"],
        &[("XDG_RUNTIME_DIR", runtime.as_str())],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let text = stderr_of(&output);
    assert!(text.contains("unknown_fleet"), "{text}");
    assert!(
        text.contains("no configured fleet matches this name"),
        "{text}"
    );
    assert_eq!(&tree(home.path()), &before, "unknown fleet verify wrote");

    // A daemon whose hello announces no `fleets` capability.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".omp/agent",
        &json_fixture_args(&["stdio-bridge", "--fleet", "review"]),
    );
    let runtime = home.path().join("run");
    fs::create_dir_all(&runtime).expect("runtime directory");
    set_mode(&runtime, 0o700);
    let listener =
        std::os::unix::net::UnixListener::bind(runtime.join("acporter.sock")).expect("listener");
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("a hello client");
        let mut writer = stream.try_clone().expect("a cloned hello stream");
        let mut reader = std::io::BufReader::new(stream);
        let mut line = Vec::new();
        let _ = std::io::BufRead::read_until(&mut reader, b'\n', &mut line);
        let _ = std::io::Write::write_all(
            &mut writer,
            b"{\"ok\":{\"revision\":1,\"build\":\"fixture\",\"spawnAgent\":true}}\n",
        );
    });
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "omp", "--verify", "--fleet", "review"],
        &[("XDG_RUNTIME_DIR", runtime.to_str().expect("utf-8 runtime"))],
    );
    server.join().expect("the scripted daemon serves one hello");
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let text = stderr_of(&output);
    assert!(text.contains("does not support fleets"), "{text}");
    assert_eq!(&tree(home.path()), &before, "fleet-less verify wrote");

    // No daemon at all: the socket is missing.
    let home = tempfile::tempdir().expect("temporary home");
    write_agent_fixture(
        home.path(),
        ".omp/agent",
        &json_fixture_args(&["stdio-bridge", "--fleet", "review"]),
    );
    let before = tree(home.path());
    let output = run(
        home.path(),
        &["setup", "omp", "--verify", "--fleet", "review"],
        &[],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let text = stderr_of(&output);
    assert!(text.contains("cannot connect to the daemon"), "{text}");
    assert_eq!(&tree(home.path()), &before, "offline verify wrote");
}

/// The documented downgrade procedure: the fleet registration loses only
/// its fleet arguments, the fleet definitions leave the trusted registry,
/// and the bare verification passes while every unrelated host setting
/// stays byte-identical.
#[test]
#[ignore]
fn fleet_downgrade_restores_the_bare_registration() {
    let bare_dir = support::private_dir();
    let mut bare_daemon =
        support::Daemon::launch_with_config(&[], &[], &[], &[], Some(bare_dir.path()), "");
    bare_daemon.await_ready();
    let bare_runtime = bare_daemon
        .runtime
        .to_str()
        .expect("utf-8 runtime")
        .to_owned();
    let fleet_dir = support::private_dir();
    let mut fleet_daemon = support::Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(fleet_dir.path()),
        "\n[fleets.review]\ndescription = \"Review fleet\"\n",
    );
    fleet_daemon.await_ready();
    let fleet_runtime = fleet_daemon
        .runtime
        .to_str()
        .expect("utf-8 runtime")
        .to_owned();

    for host in ["pi", "codex", "omp", "dsh", "agy", "droid"] {
        let version = require(host);
        let home = tempfile::tempdir().expect("temporary home");
        if host == "dsh" {
            bootstrap_dsh(home.path());
        }
        let profile: &[&str] = if host == "dsh" {
            &["--profile", "acp"]
        } else if host == "codex" {
            &["--profile", "work"]
        } else {
            &[]
        };
        let sibling = json!({"command": "/bin/true", "args": []});
        let (destination, fleet_text, bare_text, overlay) = match host {
            "omp" => {
                let fleet = json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge", "--fleet", "review"]}, "legacy": sibling}, "disabledServers": ["legacy"]});
                let bare = json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"]}, "legacy": sibling}, "disabledServers": ["legacy"]});
                let agent = home.path().join(".omp/agent");
                fs::create_dir_all(&agent).expect("agent directory");
                (
                    agent.join("mcp.json"),
                    fleet.to_string(),
                    bare.to_string(),
                    None,
                )
            }
            "droid" => {
                let fleet = json!({"mcpServers": {"acporter": {"type": "stdio", "command": EXE, "args": ["stdio-bridge", "--fleet", "review"], "disabled": false}, "legacy": {"type": "stdio", "command": "/bin/true", "args": [], "disabled": true}}});
                let bare = json!({"mcpServers": {"acporter": {"type": "stdio", "command": EXE, "args": ["stdio-bridge"], "disabled": false}, "legacy": {"type": "stdio", "command": "/bin/true", "args": [], "disabled": true}}});
                let factory = home.path().join(".factory");
                fs::create_dir_all(&factory).expect("factory directory");
                (
                    factory.join("mcp.json"),
                    fleet.to_string(),
                    bare.to_string(),
                    None,
                )
            }
            "agy" | "pi" => {
                let fleet = json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge", "--fleet", "review"]}, "legacy": sibling}});
                let bare = json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"]}, "legacy": sibling}});
                let dir = if host == "agy" {
                    home.path().join(".gemini/config")
                } else {
                    home.path().join(".pi/agent")
                };
                let file = if host == "agy" {
                    "mcp_config.json"
                } else {
                    "mcp.json"
                };
                fs::create_dir_all(&dir).expect("config directory");
                (dir.join(file), fleet.to_string(), bare.to_string(), None)
            }
            "codex" => {
                let codex = home.path().join(".codex");
                fs::create_dir_all(&codex).expect("codex home");
                // Codex rejects a non-boolean `features` value when it
                // loads the bootstrap configuration.
                let legacy = "[mcp_servers.legacy]\ncommand = \"/bin/true\"\nargs = []\n[features]\nfoo = true\n";
                let fleet = format!(
                    "[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\", \"--fleet\", \"review\"]\n{legacy}"
                );
                let bare = format!(
                    "[mcp_servers.acporter]\ncommand = \"{EXE}\"\nargs = [\"stdio-bridge\"]\n{legacy}"
                );
                let overlay_text = "[mcp_servers.acporter]\ntool_timeout_sec = 1865\n";
                let overlay_path = codex.join("work.config.toml");
                fs::write(&overlay_path, overlay_text).expect("codex overlay written");
                (
                    codex.join("config.toml"),
                    fleet,
                    bare,
                    Some((overlay_path, overlay_text.to_owned())),
                )
            }
            "dsh" => {
                let patch = home.path().join(".dsh/profiles/acp/cordis.patch.yml");
                let acporter = |args: &str| {
                    format!(
                        "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: '{EXE}'\n        args:\n{args}"
                    )
                };
                let legacy = "- insert:\n    - id: mcp-legacy\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: legacy\n        transport: stdio\n        command: '/bin/true'\n        args: []\n";
                let fleet_args =
                    "          - stdio-bridge\n          - --fleet\n          - 'review'\n";
                let bare_args = "          - stdio-bridge\n";
                let fleet = format!("{}{legacy}", acporter(fleet_args));
                let bare = format!("{}{legacy}", acporter(bare_args));
                (patch, fleet, bare, None)
            }
            other => unreachable!("{other}"),
        };
        fs::write(&destination, &fleet_text).expect("fleet registration written");

        let mut fleet_verify_args: Vec<&str> = vec!["setup", host, "--verify"];
        fleet_verify_args.extend_from_slice(profile);
        fleet_verify_args.extend(["--fleet", "review"]);
        let mut verify_args: Vec<&str> = vec!["setup", host, "--verify"];
        verify_args.extend_from_slice(profile);
        let fleet_env = [("XDG_RUNTIME_DIR", fleet_runtime.as_str())];
        let before = stat(&destination);
        let verified = run(home.path(), &fleet_verify_args, &fleet_env);
        assert_eq!(
            verified.status.code(),
            Some(0),
            "{host} fleet verify before the downgrade: {}",
            stderr_of(&verified)
        );
        assert_eq!(json(&verified)["fleet"], "review", "{host}");
        assert_eq!(stat(&destination), before, "{host} fleet verify wrote");

        fs::write(&destination, &bare_text).expect("bare registration written");
        let restored = stat(&destination);
        let bare_env = [("XDG_RUNTIME_DIR", bare_runtime.as_str())];
        let bare = run(home.path(), &verify_args, &bare_env);
        assert_eq!(
            bare.status.code(),
            Some(0),
            "{host} bare verify: {}",
            stderr_of(&bare)
        );
        let report = json(&bare);
        assert_eq!(report["status"], "registered", "{host}");
        assert!(
            report.get("fleet").is_none(),
            "{host} bare verify still reports a fleet: {report}"
        );
        assert_eq!(stat(&destination), restored, "{host} bare verify wrote");
        if let Some((overlay_path, overlay_text)) = &overlay {
            assert_eq!(
                fs::read_to_string(overlay_path).expect("the overlay reads"),
                *overlay_text,
                "{host} overlay changed"
            );
        }

        let mut refused_args: Vec<&str> = vec!["setup", host, "--verify"];
        refused_args.extend_from_slice(profile);
        refused_args.extend(["--fleet", "review"]);
        let refused = run(home.path(), &refused_args, &bare_env);
        assert_eq!(
            refused.status.code(),
            Some(1),
            "{host} fleet verify after the downgrade: {}",
            stderr_of(&refused)
        );
        // The downgraded registration is bare, so the requested fleet
        // launch conflicts with the stored argv and setup refuses before
        // it consults the daemon: `unknown_fleet` is a daemon fault and
        // this state never reaches one.
        let text = stderr_of(&refused);
        assert!(
            text.contains("already registers acporter with a different command"),
            "{host}: {text}"
        );
        assert_eq!(stat(&destination), restored, "{host} fleet refuse wrote");
        println!("SETUP_RECORD | {host} downgrade | {version} | bare registered");
    }
}

/// A fleet registration that turns bare during the native readback still
/// verifies without the re-check after it: the fake reader names the
/// fleet launch, so only the re-classification catches the lost fleet.
/// The refusal names the destination and keeps the intervening bare edit.
#[test]
#[ignore]
fn fleet_verify_refuses_a_registration_changed_during_the_readback() {
    let fleet_dir = support::private_dir();
    let mut fleet_daemon = support::Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(fleet_dir.path()),
        "\n[fleets.review]\ndescription = \"Review fleet\"\n",
    );
    fleet_daemon.await_ready();
    let runtime = fleet_daemon
        .runtime
        .to_str()
        .expect("utf-8 runtime")
        .to_owned();

    let home = tempfile::tempdir().expect("temporary home");
    let destination = write_agent_fixture(
        home.path(),
        ".pi/agent",
        &json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge", "--fleet", "review"]}}})
            .to_string(),
    );
    let bare =
        json!({"mcpServers": {"acporter": {"command": EXE, "args": ["stdio-bridge"]}}}).to_string();
    let listed = json!({
        "servers": [{
            "name": "acporter",
            "enabled": true,
            "state": "connected",
            "transport": format!("{EXE} stdio-bridge --fleet review"),
            "source": destination.to_string_lossy(),
            "tools": ["acp_spawn", "acp_send", "acp_close", "acp_status"],
        }],
    })
    .to_string();
    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$ACP_REWRITE\" > \"$HOME/.pi/agent/mcp.json\"\ncat <<'EOF'\n{listed}\nEOF\n"
    );
    let bin = write_fake(home.path(), "pi", &body);
    let path = path_with(&bin);
    let output = run(
        home.path(),
        &["setup", "pi", "--verify", "--fleet", "review"],
        &[
            ("PATH", path.as_str()),
            ("ACP_REWRITE", bare.as_str()),
            ("XDG_RUNTIME_DIR", runtime.as_str()),
        ],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(output.stdout, b"", "verify wrote stdout");
    let text = stderr_of(&output);
    assert!(
        text.contains("already registers acporter with a different command"),
        "{text}"
    );
    assert!(
        text.contains(destination.to_str().expect("utf-8 destination")),
        "{text}"
    );
    let kept = fs::read_to_string(&destination).expect("rewritten destination");
    assert_eq!(kept, format!("{bare}\n"), "the intervening edit was lost");
}

/// One omp fixture table with the given launch arguments.
fn json_fixture_args(args: &[&str]) -> String {
    json!({"mcpServers": {"acporter": {"command": EXE, "args": args}}}).to_string()
}

#[test]
#[ignore]
fn host_acceptance_matrix() {
    for host in ["pi", "codex", "omp", "dsh", "agy", "droid"] {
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
            "agy" | "codex" | "pi" | "droid" => {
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
                    "droid" => home.path().join(".factory/mcp.json"),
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
                "droid" => "droid mcp list, bridge tools/list",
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

    // The fleet pass: the printed fleet registration applies, verifies
    // against a live fleet daemon, and repeats byte-identically.
    let fleet_dir = support::private_dir();
    let mut fleet_daemon = support::Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(fleet_dir.path()),
        "\n[fleets.review]\ndescription = \"Review fleet\"\n",
    );
    fleet_daemon.await_ready();
    let fleet_runtime = fleet_daemon
        .runtime
        .to_str()
        .expect("utf-8 runtime")
        .to_owned();
    let fleet_env = [("XDG_RUNTIME_DIR", fleet_runtime.as_str())];
    for host in ["pi", "codex", "omp", "dsh", "agy", "droid"] {
        let version = require(host);
        let home = tempfile::tempdir().expect("temporary home");
        if host == "dsh" {
            bootstrap_dsh(home.path());
        }
        let profile: &[&str] = if host == "dsh" {
            &["--profile", "acp"]
        } else {
            &[]
        };
        let mut args: Vec<&str> = vec!["setup", host];
        args.extend_from_slice(profile);
        args.extend(["--fleet", "review"]);
        let instruction = run(home.path(), &args, &[]);
        assert_eq!(
            instruction.status.code(),
            Some(0),
            "{host} fleet instruction: {}",
            stderr_of(&instruction)
        );
        let destination = apply_fleet_instruction(host, home.path(), &instruction);
        if host == "codex" {
            patch_codex_timeout(&destination);
        }
        let before = stat(&destination);
        let mut verify_args: Vec<&str> = vec!["setup", host, "--verify"];
        verify_args.extend_from_slice(profile);
        verify_args.extend(["--fleet", "review"]);
        let verified = run(home.path(), &verify_args, &fleet_env);
        assert_eq!(
            verified.status.code(),
            Some(0),
            "{host} fleet verify: {}",
            stderr_of(&verified)
        );
        let report = json(&verified);
        assert_eq!(report["status"], "registered", "{host}");
        assert_eq!(report["fleet"], "review", "{host}");
        let evidence = report["evidence"].as_str().expect("evidence").to_owned();
        assert_eq!(
            evidence,
            match host {
                "pi" => "pi mcp list",
                "codex" => "codex mcp get",
                "omp" => "config readback, bridge tools/list",
                "dsh" => "dsh --dump-config, bridge tools/list",
                "agy" => "agy mcp list, bridge tools/list",
                "droid" => "droid mcp list, bridge tools/list",
                _ => unreachable!(),
            },
            "{host}"
        );
        let repeat = run(home.path(), &verify_args, &fleet_env);
        assert_eq!(
            repeat.status.code(),
            Some(0),
            "{host} fleet repeat: {}",
            stderr_of(&repeat)
        );
        assert_eq!(
            repeat.stdout, verified.stdout,
            "{host} fleet verify differs"
        );
        assert_eq!(stat(&destination), before, "{host} fleet verify wrote");
        // Pi proves the scoped argv is required: downgrading to the bare
        // registration must fail the fleet verify as a classification
        // conflict and change nothing.
        if host == "pi" {
            let bare = run(home.path(), &["setup", "pi"], &[]);
            assert_eq!(
                bare.status.code(),
                Some(0),
                "pi bare instruction: {}",
                stderr_of(&bare)
            );
            apply_fleet_instruction(host, home.path(), &bare);
            let bare_before = stat(&destination);
            let refused = run(home.path(), &verify_args, &fleet_env);
            assert_ne!(
                refused.status.code(),
                Some(0),
                "pi fleet verify accepted a bare transport"
            );
            let combined = format!(
                "{}{}",
                String::from_utf8_lossy(&refused.stdout),
                String::from_utf8_lossy(&refused.stderr)
            );
            assert!(
                combined.contains("already registers acporter with a different command"),
                "pi bare transport refusal: {combined}"
            );
            assert_eq!(stat(&destination), bare_before, "pi fleet refuse wrote");
        }
        println!(
            "SETUP_RECORD | {host} fleet review | {version} | {} | registered | {evidence}",
            destination.display()
        );
    }
}
