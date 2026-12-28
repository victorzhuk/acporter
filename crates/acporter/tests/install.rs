//! `acporter install` acceptance in a disposable home and manager: the
//! healthy path, recovery of each prior activation, a foreign daemon
//! build, first-install cleanup, a concurrent operator edit, a failed
//! prior daemon, garbled manager reports refused before writes, a stop
//! that fails aborts staging, and an incomplete recovery that never
//! restarts the service.
//!
//! Every scenario runs behind the disposable manager wrapper
//! (`tests/support/manager.sh`), which sets `ACP_TEST_MANAGER` and owns
//! the runtime directory; `%h` in the packaged unit resolves into the
//! wrapper's private home, so no scenario touches the real home.

use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Arc,
    thread,
    time::Duration,
};

use serde_json::{Value, json};

use support::{Client, Reply};

mod support;

/// The unit the installer replaces.
const UNIT: &str = "acporter.service";
/// Where the installer keeps its backups under the state directory.
const BACKUPS: &str = "state/acporter/install/backups";

fn candidate() -> PathBuf {
    std::env::var_os("ACP_RELEASE_EXE").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_acporter")),
        PathBuf::from,
    )
}

fn packaged_unit() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../release/acporter.service")
}

fn packaged_bytes() -> Vec<u8> {
    fs::read(packaged_unit()).expect("the packaged unit exists")
}

/// The previous unit: the packaged text with its description renamed.
fn previous_bytes() -> Vec<u8> {
    let text = String::from_utf8(packaged_bytes()).expect("the packaged unit is utf-8");
    let renamed = text.replace(
        "Description=acporter session broker",
        "Description=acporter (previous)",
    );
    assert_ne!(renamed, text, "the packaged unit description changed");
    renamed.into_bytes()
}

/// A unit the candidate service cannot start.
fn broken_unit(dir: &Path) -> PathBuf {
    let text = String::from_utf8(packaged_bytes()).expect("the packaged unit is utf-8");
    let broken = text.replace(
        "ExecStart=%h/.local/bin/acporter daemon",
        "ExecStart=/nonexistent/acporter daemon",
    );
    assert_ne!(broken, text, "the packaged ExecStart line changed");
    let path = dir.join("broken.service");
    fs::write(&path, broken).expect("the broken unit is written");
    path
}

fn wrapper_bytes(candidate: &Path) -> Vec<u8> {
    format!("#!/bin/sh\nexec {:?} \"$@\"\n", candidate.display()).into_bytes()
}

fn version() -> String {
    let output = Command::new(candidate())
        .arg("--version")
        .output()
        .expect("the candidate runs");
    assert_eq!(output.status.code(), Some(0), "--version failed");
    let line = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    line.strip_prefix("acporter ")
        .expect("the version line")
        .to_owned()
}

fn require_prerequisites() {
    let program = "systemd-run";
    let found = std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).any(|dir| dir.join(program).is_file()))
        .unwrap_or(false);
    assert!(
        found,
        "{program} must be on PATH; the scenario cannot be skipped"
    );
    assert!(
        std::env::var("ACP_TEST_MANAGER").ok().as_deref() == Some("1"),
        "ACP_TEST_MANAGER must be 1; the scenarios refuse to run outside tests/support/manager.sh"
    );
    assert!(
        std::env::var_os("ACP_TEST_REAL_HOME").is_some(),
        "ACP_TEST_REAL_HOME must be set; the sandbox guard needs the real home"
    );
}

fn socket() -> PathBuf {
    PathBuf::from(std::env::var("XDG_RUNTIME_DIR").expect("XDG_RUNTIME_DIR is set"))
        .join("acporter.sock")
}

/// One scenario's private home and unit locations inside the manager.
struct Sandbox {
    home: PathBuf,
    unit: PathBuf,
    drop_in_dir: PathBuf,
    exec_conf: PathBuf,
}

impl Sandbox {
    /// Panics outside the manager wrapper; owns a fresh 0700 home (the
    /// wrapper's private home, cleared of earlier scenarios) and points
    /// the unit's telemetry at it.
    fn open() -> Sandbox {
        assert_eq!(
            std::env::var("ACP_TEST_MANAGER").ok().as_deref(),
            Some("1"),
            "the installer scenarios need tests/support/manager.sh"
        );
        let config = std::env::var_os("XDG_CONFIG_HOME").expect("XDG_CONFIG_HOME is set");
        let runtime = std::env::var_os("XDG_RUNTIME_DIR").expect("XDG_RUNTIME_DIR is set");
        assert!(
            Path::new(&config).is_absolute(),
            "XDG_CONFIG_HOME is relative"
        );
        assert!(
            Path::new(&runtime).is_absolute(),
            "XDG_RUNTIME_DIR is relative"
        );
        let home = PathBuf::from(&runtime)
            .parent()
            .expect("the runtime has a parent")
            .join("home");
        assert!(
            home.is_dir(),
            "the manager home {} is missing",
            home.display()
        );
        let real_home = PathBuf::from(
            std::env::var_os("ACP_TEST_REAL_HOME")
                .expect("ACP_TEST_REAL_HOME is set; the sandbox guard needs the real home"),
        );
        assert_ne!(
            home,
            real_home,
            "the manager home {} is the real home; refusing to clear it",
            home.display()
        );
        for entry in fs::read_dir(&home).expect("the manager home is readable") {
            let path = entry.expect("the home entry is readable").path();
            let removed = if path.is_dir() {
                fs::remove_dir_all(&path)
            } else {
                fs::remove_file(&path)
            };
            expect_clean(removed, &path);
        }
        set_mode(&home, 0o700);
        let config = PathBuf::from(config);
        let unit_dir = config.join("systemd/user");
        let drop_in_dir = unit_dir.join("acporter.service.d");
        expect_clean(fs::create_dir_all(&drop_in_dir), &drop_in_dir);
        expect_clean(
            fs::write(
                drop_in_dir.join("state.conf"),
                format!(
                    "[Service]\nEnvironment=XDG_STATE_HOME={}\n",
                    home.join("state").display()
                ),
            ),
            drop_in_dir.join("state.conf").as_path(),
        );
        Sandbox {
            home,
            unit: unit_dir.join(UNIT),
            exec_conf: drop_in_dir.join("exec.conf"),
            drop_in_dir,
        }
    }

    /// Starts (or stops) overriding the unit's `ExecStart` with the
    /// sandbox binary path. The override only ever covers starts that
    /// must succeed — the prior service and the packaged install;
    /// scenarios asserting a broken unit remove it first, so the unit
    /// file's own `ExecStart` decides and the break is not masked.
    fn sandbox_exec(&self, on: bool) {
        if on {
            expect_clean(
                fs::write(
                    &self.exec_conf,
                    format!(
                        "[Service]\nExecStart=\nExecStart={} daemon\n",
                        self.bin().display()
                    ),
                ),
                &self.exec_conf,
            );
        } else {
            let _ = fs::remove_file(&self.exec_conf);
        }
        self.systemctl(&["daemon-reload"]);
    }

    /// The unit's expanded `ExecStart` must resolve to the sandbox
    /// binary; checked before anything activates the unit.
    fn assert_sandbox_exec(&self, when: &str) {
        let output = self.systemctl(&["show", UNIT, "-p", "ExecStart", "--value"]);
        let exec = String::from_utf8_lossy(&output.stdout);
        let expanded = exec
            .split("path=")
            .nth(1)
            .map(|rest| rest.split(" ;").next().unwrap_or_default().to_owned())
            .unwrap_or_default();
        let bin = self.bin();
        assert_eq!(
            expanded,
            bin.to_string_lossy(),
            "{when}: the unit resolves ExecStart to {expanded:?}, expected the sandbox binary"
        );
    }

    fn bin(&self) -> PathBuf {
        self.home.join(".local/bin/acporter")
    }

    fn backups(&self) -> PathBuf {
        self.home.join(BACKUPS)
    }

    /// The `acporter install` command with a private environment whose
    /// `HOME` is this home; the current directory is the home. Stderr is
    /// piped, so a caller can read it after `wait()` consumed the status.
    fn command(&self, exe: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(exe);
        command.args(args);
        command.stderr(std::process::Stdio::piped());
        command.env_clear();
        command.env("HOME", &self.home);
        command.env(
            "XDG_CONFIG_HOME",
            std::env::var_os("XDG_CONFIG_HOME").expect("XDG_CONFIG_HOME is set"),
        );
        command.env(
            "XDG_RUNTIME_DIR",
            std::env::var_os("XDG_RUNTIME_DIR").expect("XDG_RUNTIME_DIR is set"),
        );
        command.env("XDG_STATE_HOME", self.home.join("state"));
        if let Some(bus) = std::env::var_os("DBUS_SESSION_BUS_ADDRESS") {
            command.env("DBUS_SESSION_BUS_ADDRESS", bus);
        }
        command.env("PATH", std::env::var_os("PATH").expect("PATH is not set"));
        command.env("LANG", "C");
        if let Some(tmpdir) = std::env::var_os("TMPDIR") {
            command.env("TMPDIR", tmpdir);
        }
        command.current_dir(&self.home);
        command
    }

    fn run(&self, exe: &Path, args: &[&str]) -> Output {
        self.command(exe, args)
            .output()
            .expect("the installer runs")
    }

    /// An inheriting `systemctl --user` call of the enclosing manager.
    fn systemctl(&self, args: &[&str]) -> Output {
        Command::new("systemctl")
            .arg("--user")
            .args(args)
            .output()
            .expect("systemctl --user runs")
    }

    /// The trimmed `is-active` and `is-enabled` reports of the unit.
    fn state(&self) -> (String, String) {
        let active = String::from_utf8_lossy(&self.systemctl(&["is-active", UNIT]).stdout)
            .trim()
            .to_owned();
        let enabled = String::from_utf8_lossy(&self.systemctl(&["is-enabled", UNIT]).stdout)
            .trim()
            .to_owned();
        (active, enabled)
    }

    fn wants_link(&self) -> PathBuf {
        self.unit
            .parent()
            .expect("the unit has a parent")
            .join("default.target.wants")
            .join(UNIT)
    }

    fn assert_no_backups(&self) {
        match fs::read_dir(self.backups()) {
            Ok(mut entries) => assert!(
                entries.next().is_none(),
                "the backups directory holds entries"
            ),
            Err(error) => assert_eq!(
                error.kind(),
                ErrorKind::NotFound,
                "cannot inspect the backups directory: {error}"
            ),
        }
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        support::stop_unit(UNIT);
        let _ = self.systemctl(&["disable", "--runtime", UNIT]);
        let _ = fs::remove_file(&self.unit);
        let _ = fs::remove_dir_all(&self.drop_in_dir);
        let _ = fs::remove_file(self.wants_link());
        self.systemctl(&["daemon-reload"]);
    }
}

fn expect_clean<T>(result: std::io::Result<T>, path: &Path) -> T {
    result.unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn set_mode(path: &Path, mode: u32) {
    expect_clean(
        fs::set_permissions(path, fs::Permissions::from_mode(mode)),
        path,
    );
}

/// The real `systemctl` of the test process, for shims that proxy every
/// call they do not refuse.
fn systemctl_path() -> PathBuf {
    std::env::var_os("PATH")
        .and_then(|path| {
            std::env::split_paths(&path)
                .map(|dir| dir.join("systemctl"))
                .find(|path| path.is_file())
        })
        .expect("systemctl is on PATH")
}

/// The test `PATH` with `dir` prepended, for running the installer
/// against a shimmed `systemctl`.
fn path_with(dir: &Path) -> std::ffi::OsString {
    std::env::join_paths(
        std::iter::once(dir.to_path_buf()).chain(std::env::split_paths(
            &std::env::var_os("PATH").expect("PATH is not set"),
        )),
    )
    .expect("the sandbox PATH joins")
}

/// Writes a `systemctl` shim below `dir` that exits 1 when the verb is
/// `refused`, then reports `unexpected` for `is-enabled` and exits 1,
/// proxying every other call to the real binary. Records `start` calls
/// under the returned shim directory.
fn refusing_ctl(dir: &Path, refused: &str, unexpected: &str) -> PathBuf {
    let fake = dir.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let shim = fake.join("systemctl");
    let marker = dir.join("broke-enable");
    let marker = marker.display().to_string();
    let starts = fake.join("starts");
    let starts = starts.display().to_string();
    expect_clean(
        fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \"$*\" in\n\
                 *\" {refused} \"*)\n  : > {marker:?}\n  exit 1 ;;\n\
                 *\" is-enabled \"*)\n  if [ -e {marker:?} ]; then\n    \
                 printf '%s\\n' {unexpected:?}\n    exit 1\n  fi ;;\n\
                 *\" start \"*)\n  printf 'start\\n' >> {starts:?} ;;\nesac\n\
                 exec {:?} \"$@\"\n",
                systemctl_path().display()
            ),
        ),
        &shim,
    );
    set_mode(&shim, 0o755);
    fake
}

/// Writes the wrapper binary and the previous unit, reloads the manager,
/// and puts the unit into the requested enablement and activation.
fn set_prior(sandbox: &Sandbox, enabled: bool, active: bool) {
    let bin = sandbox.bin();
    expect_clean(
        fs::create_dir_all(bin.parent().unwrap()),
        bin.parent().unwrap(),
    );
    expect_clean(fs::write(&bin, wrapper_bytes(&candidate())), &bin);
    set_mode(&bin, 0o755);
    expect_clean(fs::write(&sandbox.unit, previous_bytes()), &sandbox.unit);
    set_mode(&sandbox.unit, 0o600);
    sandbox.sandbox_exec(true);
    sandbox.assert_sandbox_exec("set_prior");
    if enabled {
        sandbox.systemctl(&["enable", UNIT]);
    } else {
        sandbox.systemctl(&["disable", UNIT]);
    }
    if active {
        sandbox.systemctl(&["start", UNIT]);
        assert!(
            support::wait_until(Duration::from_secs(20), || {
                sandbox.state().0 == "active" && Client::connect(&socket()).is_ok()
            }),
            "the previous service did not start: {:?}",
            sandbox.state()
        );
    }
}

/// Every regular file below `home` outside `.local` and `state`, as path,
/// bytes and mode, sorted by path.
fn host_tree(home: &Path) -> Vec<(PathBuf, Vec<u8>, u32)> {
    fn walk(dir: &Path, tree: &mut Vec<(PathBuf, Vec<u8>, u32)>) {
        for entry in fs::read_dir(dir).unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
        {
            let path = entry
                .unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
                .path();
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default();
            if path.is_dir() {
                if name != ".local" && name != "state" {
                    walk(&path, tree);
                }
            } else if path.is_file() {
                let bytes =
                    fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
                let mode = fs::metadata(&path)
                    .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
                    .permissions()
                    .mode()
                    & 0o7777;
                tree.push((path, bytes, mode));
            }
        }
    }
    let mut tree = Vec::new();
    walk(home, &mut tree);
    tree.sort_by(|left, right| left.0.cmp(&right.0));
    tree
}

#[test]
#[ignore]
fn healthy_install_activates_the_service_and_keeps_hosts() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let codex = sandbox.home.join(".codex/config.toml");
    expect_clean(
        fs::create_dir_all(codex.parent().unwrap()),
        codex.parent().unwrap(),
    );
    expect_clean(
        fs::write(
            &codex,
            "[mcp_servers.acporter]\ncommand = \"/bin/acporter\"\nargs = [\"stdio-bridge\"]\n",
        ),
        &codex,
    );
    let pi = sandbox.home.join(".pi/agent/mcp.json");
    expect_clean(
        fs::create_dir_all(pi.parent().unwrap()),
        pi.parent().unwrap(),
    );
    expect_clean(fs::write(&pi, json!({"mcpServers": {}}).to_string()), &pi);
    let before = host_tree(&sandbox.home);
    let tag = format!("v{version}");
    sandbox.sandbox_exec(true);
    let unit = packaged_unit().to_string_lossy().into_owned();
    let output = sandbox.run(&exe, &["install", &tag, "--unit", &unit]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.starts_with(&format!("installed acporter {version}: ")),
        "stdout: {stdout}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), fs::read(&exe).unwrap());
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), packaged_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o644
    );
    assert_eq!(sandbox.state(), ("active".to_owned(), "enabled".to_owned()));
    let main_pid: u32 = support::unit(UNIT)["MainPID"].parse().expect("MainPID");
    assert!(main_pid > 0, "the service has no main process");
    let running = std::fs::read_link(format!("/proc/{main_pid}/exe"))
        .unwrap_or_else(|error| panic!("/proc/{main_pid}/exe: {error}"));
    assert_eq!(running, sandbox.bin(), "the service runs another binary");
    sandbox.assert_sandbox_exec("healthy install");
    let mut client = Client::connect(&socket()).expect("the daemon socket answers");
    assert_eq!(client.build(), version, "the daemon reports another build");
    assert!(
        matches!(
            client.call(support::status(&sandbox.home), Duration::from_secs(5)),
            Reply::Ok(_)
        ),
        "status did not answer"
    );
    drop(client);
    assert_eq!(host_tree(&sandbox.home), before, "hosts changed");
    sandbox.assert_no_backups();
    let second = sandbox.run(&exe, &["install", &tag, "--unit", &unit]);
    assert_eq!(
        second.status.code(),
        Some(0),
        "second install: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("expires its active session handles"),
        "stderr: {stderr}"
    );
    let (active, enabled) = sandbox.state();
    println!(
        "INSTALL_RECORD | healthy | build={version} | active={active} enabled={enabled} | hosts=unchanged"
    );
}

#[test]
#[ignore]
fn failed_upgrade_restores_files_and_each_prior_activation() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let broken = broken_unit(&sandbox.home);
    let tag = format!("v{version}");
    for (enabled, active) in [(true, true), (true, false), (false, false)] {
        set_prior(&sandbox, enabled, active);
        let expected = sandbox.state();
        sandbox.sandbox_exec(false);
        let output = sandbox.run(
            &exe,
            &["install", &tag, "--unit", broken.to_string_lossy().as_ref()],
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "install {enabled}/{active}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.ends_with("; previous files and activation restored\n"),
            "stderr: {stderr}"
        );
        assert_eq!(
            fs::read(sandbox.bin()).unwrap(),
            wrapper_bytes(&exe),
            "the wrapper binary was not restored"
        );
        assert_eq!(
            fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
            0o755
        );
        assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
        assert_eq!(
            fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
            0o600
        );
        assert_eq!(sandbox.state(), expected, "the activation did not return");
        sandbox.assert_sandbox_exec("rollback restart");
        if active {
            let mut client = Client::connect(&socket()).expect("the previous daemon answers again");
            assert!(
                matches!(
                    client.call(support::status(&sandbox.home), Duration::from_secs(5)),
                    Reply::Ok(_)
                ),
                "status did not answer after the recovery"
            );
        }
        sandbox.assert_no_backups();
        let prior = format!(
            "{}/{}",
            if enabled { "enabled" } else { "disabled" },
            if active { "active" } else { "inactive" }
        );
        println!("INSTALL_RECORD | rollback | prior={prior} | files=restored activation=restored");
    }
}

#[test]
#[ignore]
fn failed_readiness_preserves_exact_enablement() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let broken = broken_unit(&sandbox.home);
    let tag = format!("v{version}");
    let prior = previous_bytes();
    let assert_restored = |expected: &(String, String), unit_bytes: &[u8], shim: Option<&Path>| {
        let broken_arg = broken.to_string_lossy();
        let args = ["install", &tag, "--unit", broken_arg.as_ref()];
        let output = match shim {
            Some(dir) => sandbox
                .command(&exe, &args)
                .env("PATH", path_with(dir))
                .output()
                .expect("the installer runs"),
            None => sandbox.run(&exe, &args),
        };
        assert_eq!(
            output.status.code(),
            Some(1),
            "install: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.ends_with("; previous files and activation restored\n"),
            "stderr: {stderr}"
        );
        assert_eq!(
            fs::read(sandbox.bin()).unwrap(),
            wrapper_bytes(&exe),
            "the wrapper binary was not restored"
        );
        assert_eq!(
            fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
            0o755
        );
        assert_eq!(fs::read(&sandbox.unit).unwrap(), unit_bytes);
        assert_eq!(
            fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
            0o600
        );
        assert_eq!(&sandbox.state(), expected, "the enablement changed");
        sandbox.assert_no_backups();
    };

    set_prior(&sandbox, false, false);
    let static_unit = {
        let text = String::from_utf8(prior.clone()).expect("the previous unit is utf-8");
        let (before, install) = text
            .split_once("[Install]")
            .expect("the previous unit has an [Install] section");
        assert!(
            install.contains("WantedBy=default.target"),
            "the packaged [Install] section changed"
        );
        before.as_bytes().to_vec()
    };
    expect_clean(fs::write(&sandbox.unit, &static_unit), &sandbox.unit);
    sandbox.sandbox_exec(false);
    let static_state = sandbox.state();
    assert_eq!(static_state, ("inactive".to_owned(), "static".to_owned()));
    let fake = sandbox.home.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let shim = fake.join("systemctl");
    let ctl = systemctl_path();
    let observed = fake.join("observed");
    let observed_arg = observed.display().to_string();
    let wants_arg = sandbox.wants_link().display().to_string();
    expect_clean(
        fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \"$*\" in\n\
                 *\" start \"*)\n\
                   if [ ! -e {observed_arg:?} ]; then\n\
                     enabled=$({:?} --user is-enabled acporter.service 2>/dev/null)\n\
                     if [ \"$enabled\" != \"disabled\" ] || [ -e {wants_arg:?} ] || \
                     [ -L {wants_arg:?} ]; then\n\
                       exit 3\n\
                     fi\n\
                     : > {observed_arg:?}\n\
                   fi ;;\n\
                 esac\nexec {:?} \"$@\"\n",
                ctl.display(),
                ctl.display(),
            ),
        ),
        &shim,
    );
    set_mode(&shim, 0o755);
    assert_restored(&static_state, &static_unit, Some(&fake));
    assert!(
        observed.exists(),
        "the shim did not observe the candidate start"
    );

    set_prior(&sandbox, false, false);
    let target = sandbox.home.join("linked/acporter.service");
    expect_clean(
        fs::create_dir_all(target.parent().unwrap()),
        target.parent().unwrap(),
    );
    expect_clean(fs::write(&target, &prior), &target);
    set_mode(&target, 0o600);
    expect_clean(fs::remove_file(&sandbox.unit), &sandbox.unit);
    let canonical_target = fs::canonicalize(&target).expect("the linked target resolves");
    expect_clean(
        std::os::unix::fs::symlink(&target, &sandbox.unit),
        &sandbox.unit,
    );
    sandbox.sandbox_exec(false);
    let linked_state = sandbox.state();
    assert_eq!(linked_state, ("inactive".to_owned(), "linked".to_owned()));
    assert_restored(&linked_state, &prior, None);
    assert_eq!(
        fs::read_link(&sandbox.unit).expect("the unit stays a link"),
        target
    );
    assert_eq!(
        fs::canonicalize(&sandbox.unit).expect("the link still resolves"),
        canonical_target
    );
    assert_eq!(fs::read(&target).expect("the target is readable"), prior);
    assert_eq!(
        fs::metadata(&target).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    expect_clean(fs::remove_file(&sandbox.unit), &sandbox.unit);
    expect_clean(
        fs::remove_dir_all(target.parent().unwrap()),
        target.parent().unwrap(),
    );

    set_prior(&sandbox, false, false);
    sandbox.systemctl(&["enable", "--runtime", UNIT]);
    sandbox.sandbox_exec(false);
    let runtime_state = sandbox.state();
    assert_eq!(
        runtime_state,
        ("inactive".to_owned(), "enabled-runtime".to_owned())
    );
    assert_restored(&runtime_state, &prior, None);
    sandbox.systemctl(&["disable", "--runtime", UNIT]);
    sandbox.systemctl(&["daemon-reload"]);
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "disabled".to_owned())
    );
    println!(
        "INSTALL_RECORD | exact-enablement | prior=static,linked,enabled-runtime | \
         files=restored"
    );
}

#[test]
#[ignore]
fn foreign_daemon_build_fails_readiness_and_restores() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    set_prior(&sandbox, true, false);
    let sock = socket();
    let _ = fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock).expect("the fake socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server = thread::spawn(move || {
        while !server_stop.load(std::sync::atomic::Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => serve_fake_daemon(stream),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    let tag = format!("v{version}");
    let unit = packaged_unit().to_string_lossy().into_owned();
    let output = sandbox.run(&exe, &["install", &tag, "--unit", &unit]);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = server.join();
    let _ = fs::remove_file(&sock);
    assert_eq!(
        output.status.code(),
        Some(1),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!(
            "the socket answers with build 0.0.1, expected {version}"
        )),
        "stderr: {stderr}"
    );
    assert!(
        stderr.ends_with("; previous files and activation restored\n"),
        "stderr: {stderr}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "enabled".to_owned())
    );
    sandbox.assert_no_backups();
    println!(
        "INSTALL_RECORD | foreign-build | found=0.0.1 expected={version} | files=restored activation=restored"
    );
}

/// Answers the hello with a foreign build and every other frame with an
/// empty session list, until the installer disconnects.
fn serve_fake_daemon(stream: std::os::unix::net::UnixStream) {
    let mut writer = stream
        .try_clone()
        .expect("the fake connection is duplicated");
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        let reply = if frame.get("op").and_then(Value::as_str) == Some("hello") {
            json!({"ok": {"revision": 1, "build": "0.0.1"}})
        } else {
            json!({"id": frame.get("id").cloned().unwrap_or(json!(0)), "ok": {"sessions": []}})
        };
        writeln!(writer, "{reply}").expect("the fake reply is written");
        line.clear();
    }
}

#[test]
#[ignore]
fn first_install_failure_removes_new_files() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let broken = broken_unit(&sandbox.home);
    let tag = format!("v{version}");
    let output = sandbox.run(
        &exe,
        &["install", &tag, "--unit", broken.to_string_lossy().as_ref()],
    );
    assert_eq!(
        output.status.code(),
        Some(1),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.ends_with("; the new files were removed\n"),
        "stderr: {stderr}"
    );
    assert!(!sandbox.bin().exists(), "the binary was left behind");
    assert!(!sandbox.unit.exists(), "the unit was left behind");
    assert!(!sandbox.wants_link().exists(), "the unit stayed enabled");
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "not-found".to_owned())
    );
    sandbox.assert_no_backups();
    println!("INSTALL_RECORD | first-install | files=removed");
}

#[test]
#[ignore]
fn concurrent_edit_is_kept_and_reported() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    set_prior(&sandbox, true, true);
    sandbox.sandbox_exec(false);
    let broken = broken_unit(&sandbox.home);
    let edited = sandbox.home.join("operator-edit.service");
    expect_clean(fs::write(&edited, "operator edit\n"), &edited);
    let tag = format!("v{version}");
    let mut child = sandbox
        .command(
            &exe,
            &["install", &tag, "--unit", broken.to_string_lossy().as_ref()],
        )
        .spawn()
        .expect("the installer starts");
    let broken_bytes = fs::read(&broken).expect("the broken unit is readable");
    assert!(
        support::wait_until(Duration::from_secs(30), || fs::read(&sandbox.unit)
            .is_ok_and(|bytes| bytes == broken_bytes)),
        "the installer never replaced the unit"
    );
    fs::rename(&edited, &sandbox.unit).expect("the edit renames over the unit");
    let status = child.wait().expect("the installer waits");
    assert_eq!(status.code(), Some(1), "the installer exited otherwise");
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), b"operator edit\n");
    let stderr_bytes = child_stderr(&mut child);
    let stderr = String::from_utf8_lossy(&stderr_bytes);
    assert!(
        stderr.contains(&sandbox.unit.to_string_lossy().into_owned()),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("the edit was kept"), "stderr: {stderr}");
    let backups: Vec<PathBuf> = fs::read_dir(sandbox.backups())
        .expect("the backups directory exists")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .collect();
    assert!(
        backups.iter().any(|backup| stderr
            .contains(&backup.join("previous").to_string_lossy().into_owned())
            || stderr.contains(&backup.to_string_lossy().into_owned())),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("daemon-reload"), "stderr: {stderr}");
    assert_eq!(
        backups.len(),
        1,
        "the backups directory holds other entries"
    );
    assert_eq!(
        fs::read(backups[0].join("previous")).unwrap(),
        previous_bytes(),
        "the kept backup holds other bytes"
    );
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "enabled".to_owned())
    );
    println!(
        "INSTALL_RECORD | concurrent-edit | binary=restored unit=kept | active=inactive enabled=enabled"
    );
}

#[test]
#[ignore]
fn failed_daemon_prior_installs_as_inactive() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let bin = sandbox.bin();
    expect_clean(
        fs::create_dir_all(bin.parent().unwrap()),
        bin.parent().unwrap(),
    );
    expect_clean(fs::write(&bin, wrapper_bytes(&exe)), &bin);
    set_mode(&bin, 0o755);
    let broken = broken_unit(&sandbox.home);
    expect_clean(fs::copy(&broken, &sandbox.unit).map(|_| ()), &sandbox.unit);
    set_mode(&sandbox.unit, 0o600);
    sandbox.systemctl(&["daemon-reload"]);
    sandbox.systemctl(&["enable", UNIT]);
    sandbox.systemctl(&["start", UNIT]);
    assert!(
        support::wait_until(Duration::from_secs(20), || sandbox.state().0 == "failed")
            && support::wait_until(Duration::from_secs(20), || {
                thread::sleep(Duration::from_secs(2));
                sandbox.state().0 == "failed"
            }),
        "the prior daemon never settled in the failed state: {:?}",
        sandbox.state()
    );
    let (failed_active, failed_enabled) = sandbox.state();
    assert_eq!(failed_active, "failed");
    assert_eq!(failed_enabled, "enabled");
    let tag = format!("v{version}");
    let unit = packaged_unit().to_string_lossy().into_owned();
    let output = sandbox.run(&exe, &["install", &tag, "--unit", &unit]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.starts_with(&format!("installed acporter {version}: ")),
        "stdout: {stdout}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.is_empty(), "stderr: {stderr}");
    assert_eq!(fs::read(sandbox.bin()).unwrap(), fs::read(&exe).unwrap());
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), packaged_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600,
        "the replaced unit dropped the previous mode"
    );
    assert_eq!(sandbox.state(), ("active".to_owned(), "enabled".to_owned()));
    let main_pid: u32 = support::unit(UNIT)["MainPID"].parse().expect("MainPID");
    assert!(main_pid > 0, "the service has no main process");
    let running = std::fs::read_link(format!("/proc/{main_pid}/exe"))
        .unwrap_or_else(|error| panic!("/proc/{main_pid}/exe: {error}"));
    assert_eq!(running, sandbox.bin(), "the service runs another binary");
    let mut client = Client::connect(&socket()).expect("the daemon socket answers");
    assert_eq!(client.build(), version, "the daemon reports another build");
    assert!(
        matches!(
            client.call(support::status(&sandbox.home), Duration::from_secs(5)),
            Reply::Ok(_)
        ),
        "status did not answer"
    );
    drop(client);
    sandbox.assert_no_backups();
    println!(
        "INSTALL_RECORD | failed-prior | prior={failed_enabled}/{failed_active} | active=active enabled=enabled"
    );
}

#[test]
#[ignore]
fn garbled_manager_reports_refuse_before_writes() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    let fake = sandbox.home.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let fake_ctl = fake.join("systemctl");
    let tag = format!("v{version}");
    let unit = packaged_unit().to_string_lossy().into_owned();
    for (name, report) in [("unrecognized", "humming"), ("empty", "")] {
        let branch = if report.is_empty() {
            "*) : ;;"
        } else {
            "*) echo humming ;;"
        };
        expect_clean(
            fs::write(
                &fake_ctl,
                format!(
                    "#!/bin/sh\ncase \"$*\" in\n*show*) echo \"systemd 300\" ;;\n{branch}\nesac\n"
                ),
            ),
            &fake_ctl,
        );
        set_mode(&fake_ctl, 0o755);
        let mut command = sandbox.command(&exe, &["install", &tag, "--unit", &unit]);
        command.env("PATH", path_with(&fake));
        let output = command.output().expect("the installer runs");
        assert_eq!(
            output.status.code(),
            Some(1),
            "{name} report: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("is-enabled"), "{name} report: {stderr}");
        assert!(
            stderr.contains(&format!("reports {report:?}")),
            "{name} report: {stderr}"
        );
        assert!(
            stderr.ends_with("; nothing was replaced\n"),
            "{name} report: {stderr}"
        );
        assert!(
            !sandbox.bin().exists(),
            "{name} report: the binary was written"
        );
        assert!(
            !sandbox.unit.exists(),
            "{name} report: the unit was written"
        );
        assert!(
            !sandbox.wants_link().exists(),
            "{name} report: the unit was enabled"
        );
        assert_eq!(
            sandbox.state(),
            ("inactive".to_owned(), "not-found".to_owned()),
            "{name} report: the unit was activated"
        );
        sandbox.assert_no_backups();
    }
    println!("INSTALL_RECORD | garbled-reports | refused=before-writes | files=untouched");
}

#[test]
#[ignore]
fn failed_stop_aborts_staging_without_changes() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    set_prior(&sandbox, true, true);
    let pid_before: u32 = support::unit(UNIT)["MainPID"].parse().expect("MainPID");
    sandbox.sandbox_exec(false);
    let broken = broken_unit(&sandbox.home);
    let fake = sandbox.home.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let shim = fake.join("systemctl");
    expect_clean(
        fs::write(
            &shim,
            format!(
                "#!/bin/sh\nif [ \"$*\" = \"--user stop acporter.service\" ]; then\n  \
                 if [ ! -e \"$HOME/stop-attempted\" ]; then\n    \
                 : > \"$HOME/stop-attempted\"\n    exit 1\n  fi\nfi\nexec {:?} \"$@\"\n",
                systemctl_path().display(),
            ),
        ),
        &shim,
    );
    set_mode(&shim, 0o755);
    let tag = format!("v{version}");
    let mut command = sandbox.command(
        &exe,
        &["install", &tag, "--unit", broken.to_string_lossy().as_ref()],
    );
    command.env("PATH", path_with(&fake));
    let output = command.output().expect("the installer runs");
    assert_eq!(
        output.status.code(),
        Some(1),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("systemctl --user stop acporter.service failed: exit status 1"),
        "stderr: {stderr}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(sandbox.state(), ("active".to_owned(), "enabled".to_owned()));
    let pid_after: u32 = support::unit(UNIT)["MainPID"].parse().expect("MainPID");
    assert_eq!(pid_after, pid_before, "the previous daemon was replaced");
    assert!(
        stderr.contains("nothing was replaced (acporter.service is active)"),
        "stderr: {stderr}"
    );
    sandbox.assert_no_backups();
    println!("INSTALL_RECORD | failed-stop | files=untouched | active=active enabled=enabled");
}

#[test]
#[ignore]
fn failed_stop_restores_previous_activation_when_safe() {
    require_prerequisites();
    let exe = candidate();
    let tag = format!("v{}", version());
    for changed in [false, true] {
        let sandbox = Sandbox::open();
        set_prior(&sandbox, true, true);
        let prior_pid = support::unit(UNIT)["MainPID"].clone();
        let broken = broken_unit(&sandbox.home);
        let fake = sandbox.home.join("fake-bin");
        expect_clean(fs::create_dir_all(&fake), &fake);
        let shim = fake.join("systemctl");
        let ctl = systemctl_path();
        let edit = "\n# operator edit\n";
        let mutate = if changed {
            format!(
                "printf '%s' '{edit}' >> {:?} || exit 2",
                sandbox.unit.display()
            )
        } else {
            String::new()
        };
        fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \"$*\" in\n\
                 '--user stop acporter.service')\n\
                   printf '%s\\n' stop >> \"$HOME/stop-attempts\"\n\
                   {:?} \"$@\" || exit 2\n\
                   {mutate}\n\
                   exit 1 ;;\n\
                 '--user is-active acporter.service')\n\
                   if [ -e \"$HOME/stop-attempts\" ] && [ ! -e \"$HOME/settled\" ]; then\n\
                     : > \"$HOME/settled\"\n\
                     printf '%s\\n' deactivating\n\
                     exit 3\n\
                   fi ;;\n\
                 esac\nexec {:?} \"$@\"\n",
                ctl.display(),
                ctl.display()
            ),
        )
        .unwrap();
        set_mode(&shim, 0o755);
        let output = sandbox
            .command(&exe, &["install", &tag, "--unit", broken.to_str().unwrap()])
            .env("PATH", path_with(&fake))
            .output()
            .expect("the installer runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("systemctl --user stop acporter.service failed: exit status 1"),
            "{stderr}"
        );
        assert_eq!(
            fs::read_to_string(sandbox.home.join("stop-attempts")).unwrap(),
            "stop\n"
        );
        assert!(sandbox.home.join("settled").exists());
        assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
        assert_eq!(
            fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
            0o755
        );
        assert_eq!(
            fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
            0o600
        );
        let mut expected = previous_bytes();
        if changed {
            expected.extend_from_slice(edit.as_bytes());
            assert!(stderr.contains("restart skipped"), "{stderr}");
            assert_eq!(
                sandbox.state(),
                ("inactive".to_owned(), "enabled".to_owned())
            );
        } else {
            assert!(stderr.contains("previous activation restored"), "{stderr}");
            assert_eq!(sandbox.state(), ("active".to_owned(), "enabled".to_owned()));
            let pid = &support::unit(UNIT)["MainPID"];
            assert_ne!(pid, &prior_pid);
            assert!(support::wait_until(Duration::from_secs(5), || {
                Client::connect(&socket()).is_ok()
            }));
        }
        assert_eq!(fs::read(&sandbox.unit).unwrap(), expected);
        sandbox.assert_no_backups();
    }
}

#[test]
#[ignore]
fn staged_unit_edit_keeps_edit_and_reports_backup() {
    require_prerequisites();
    let exe = candidate();
    let tag = format!("v{}", version());
    let sandbox = Sandbox::open();
    set_prior(&sandbox, true, true);
    let fake = sandbox.home.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let shim = fake.join("systemctl");
    let ctl = systemctl_path();
    let edit = "\n# operator edit\n";
    fs::write(
        &shim,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/calls\"\ncase \"$*\" in\n\
             '--user stop acporter.service')\n\
               if [ ! -e \"$HOME/stop-attempts\" ]; then\n\
                 printf '%s\\n' stop > \"$HOME/stop-attempts\"\n\
                 {:?} \"$@\" || exit 2\n\
                 printf '%s' '{edit}' >> {:?} || exit 2\n\
                 exit 0\n\
               fi ;;\n\
             esac\nexec {:?} \"$@\"\n",
            ctl.display(),
            sandbox.unit.display(),
            ctl.display()
        ),
    )
    .unwrap();
    set_mode(&shim, 0o755);
    let unit = packaged_unit().to_string_lossy().into_owned();
    let output = sandbox
        .command(&exe, &["install", &tag, "--unit", &unit])
        .env("PATH", path_with(&fake))
        .output()
        .expect("the installer runs");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert_eq!(
        fs::read_to_string(sandbox.home.join("stop-attempts")).unwrap(),
        "stop\n"
    );
    assert!(
        stderr.contains("changed during the install; the edit was kept"),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("recovery incomplete"), "stderr: {stderr}");
    assert!(
        stderr.contains("; acporter.service is stopped"),
        "stderr: {stderr}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    let mut expected = previous_bytes();
    expected.extend_from_slice(edit.as_bytes());
    assert_eq!(fs::read(&sandbox.unit).unwrap(), expected);
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "enabled".to_owned())
    );
    let calls = fs::read_to_string(sandbox.home.join("calls")).expect("calls are logged");
    assert!(!calls.contains("daemon-reload"), "calls: {calls}");
    assert!(
        !calls.contains("--user start acporter.service"),
        "calls: {calls}"
    );
    let backups: Vec<PathBuf> = fs::read_dir(sandbox.backups())
        .expect("the backups directory exists")
        .map(|entry| entry.expect("the backup entry is readable").path())
        .collect();
    assert_eq!(backups.len(), 1, "unexpected backups: {backups:?}");
    let backup = &backups[0];
    assert!(
        stderr.contains(backup.to_string_lossy().as_ref()),
        "stderr: {stderr}"
    );
    let meta: Value = serde_json::from_slice(
        &fs::read(backup.join("meta.json")).expect("the backup meta is readable"),
    )
    .expect("the backup meta parses");
    let destination = meta["destination"].as_str().expect("the destination");
    assert!(
        destination.ends_with("acporter.service"),
        "unexpected backup destination: {destination}"
    );
    assert_eq!(
        fs::read(backup.join("previous")).unwrap(),
        previous_bytes(),
        "the unit backup holds other bytes"
    );
    println!(
        "INSTALL_RECORD | staged-edit | stop=ok | unit=kept | binary=restored | active=inactive"
    );
}

#[test]
#[ignore]
fn candidate_stop_failure_requires_stopped_readback() {
    require_prerequisites();
    let exe = candidate();
    let version = version();
    let tag = format!("v{version}");
    let unit = packaged_unit().to_string_lossy().into_owned();
    for real_stop in [false, true] {
        let sandbox = Sandbox::open();
        set_prior(&sandbox, true, true);
        let fake = sandbox.home.join("fake-bin");
        expect_clean(fs::create_dir_all(&fake), &fake);
        let shim = fake.join("systemctl");
        let ctl = systemctl_path();
        let recovery_stop = if real_stop {
            format!("{:?} \"$@\" || exit 2\nexit 1", ctl.display())
        } else {
            "exit 1".to_owned()
        };
        expect_clean(
            fs::write(
                &shim,
                format!(
                    "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/calls\"\ncase \"$*\" in\n\
                     '--user enable --no-reload acporter.service')\n\
                       : > \"$HOME/entered-recovery\"\n\
                       exit 1 ;;\n\
                     '--user stop acporter.service')\n\
                       if [ -e \"$HOME/entered-recovery\" ]; then\n\
                         {recovery_stop}\n\
                       fi ;;\n\
                     esac\nexec {:?} \"$@\"\n",
                    ctl.display()
                ),
            ),
            &shim,
        );
        set_mode(&shim, 0o755);
        let mut command = sandbox.command(&exe, &["install", &tag, "--unit", &unit]);
        command.env("PATH", path_with(&fake));
        let output = command.output().expect("the installer runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains(
                "systemctl --user enable --no-reload acporter.service failed: exit status 1"
            ),
            "stderr: {stderr}"
        );
        assert!(sandbox.home.join("entered-recovery").exists());
        let calls = fs::read_to_string(sandbox.home.join("calls")).expect("calls are logged");
        let recovery = calls
            .split_once("--user enable --no-reload acporter.service")
            .map(|(_, after)| after)
            .expect("the enable call was logged");
        if real_stop {
            assert!(
                recovery.contains("--user stop acporter.service"),
                "calls: {calls}"
            );
            assert!(stderr.contains("recovery incomplete"), "stderr: {stderr}");
            assert!(
                stderr.contains("enablement links may have changed and need operator verification"),
                "stderr: {stderr}"
            );
            assert!(
                stderr.ends_with("; acporter.service is stopped\n"),
                "stderr: {stderr}"
            );
            assert!(
                !recovery.contains("--user start acporter.service"),
                "recovery restarted the service: {calls}"
            );
            assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
            assert_eq!(
                fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
                0o755
            );
            assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
            assert_eq!(
                fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
                0o600
            );
            assert_eq!(
                sandbox.state(),
                ("inactive".to_owned(), "enabled".to_owned())
            );
            sandbox.assert_no_backups();
        } else {
            assert!(
                stderr.contains("enablement links may have changed and need operator verification"),
                "stderr: {stderr}"
            );
            assert!(stderr.contains("recovery incomplete"), "stderr: {stderr}");
            assert!(
                stderr.contains(
                    "systemctl --user stop acporter.service failed: exit status 1; \
                     acporter.service is active"
                ),
                "stderr: {stderr}"
            );
            assert!(
                !recovery.contains("daemon-reload")
                    && !recovery.contains("--user start acporter.service"),
                "calls: {calls}"
            );
            assert_eq!(fs::read(sandbox.bin()).unwrap(), fs::read(&exe).unwrap());
            assert_eq!(
                fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
                0o755
            );
            assert_eq!(fs::read(&sandbox.unit).unwrap(), packaged_bytes());
            assert_eq!(
                fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
                0o600
            );
            let backups: Vec<PathBuf> = fs::read_dir(sandbox.backups())
                .expect("the backups directory exists")
                .map(|entry| entry.expect("the backup entry is readable").path())
                .collect();
            assert_eq!(backups.len(), 2, "the backups were not both retained");
            for backup in &backups {
                assert!(
                    stderr.contains(backup.to_string_lossy().as_ref()),
                    "stderr: {stderr}"
                );
                let meta: Value = serde_json::from_slice(
                    &fs::read(backup.join("meta.json")).expect("the backup meta is readable"),
                )
                .expect("the backup meta parses");
                let destination = meta["destination"].as_str().expect("the destination");
                let expected = if destination.ends_with(".local/bin/acporter") {
                    wrapper_bytes(&exe)
                } else if destination.ends_with("acporter.service") {
                    previous_bytes()
                } else {
                    panic!("unexpected backup destination: {destination}");
                };
                assert_eq!(
                    fs::read(backup.join("previous")).unwrap(),
                    expected,
                    "backup {backup:?} holds other bytes"
                );
            }
            assert_eq!(sandbox.state(), ("active".to_owned(), "enabled".to_owned()));
            let main_pid: u32 = support::unit(UNIT)["MainPID"].parse().expect("MainPID");
            assert!(main_pid > 0, "the candidate service has no main process");
            let running = std::fs::read_link(format!("/proc/{main_pid}/exe"))
                .unwrap_or_else(|error| panic!("/proc/{main_pid}/exe: {error}"));
            assert_eq!(running, sandbox.bin(), "the service runs another binary");
            let client = Client::connect(&socket()).expect("the candidate socket answers");
            assert_eq!(client.build(), version, "the daemon reports another build");
        }
    }
}

#[test]
#[ignore]
fn incomplete_recovery_does_not_restart_the_service() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    set_prior(&sandbox, true, true);
    let started = sandbox.systemctl(&["show", UNIT, "-p", "ExecMainStartTimestamp", "--value"]);
    let started = String::from_utf8_lossy(&started.stdout).trim().to_owned();
    assert!(!started.is_empty(), "the prior service recorded no start");
    sandbox.sandbox_exec(false);
    let unit = packaged_unit().to_string_lossy().into_owned();
    let fake = refusing_ctl(&sandbox.home, "enable", "disabled");
    let tag = format!("v{version}");
    let mut command = sandbox.command(&exe, &["install", &tag, "--unit", &unit]);
    command.env("PATH", path_with(&fake));
    let output = command.output().expect("the installer runs");
    assert_eq!(
        output.status.code(),
        Some(1),
        "install: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "systemctl --user enable --no-reload acporter.service failed: exit status 1",
        ),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("recovery incomplete"), "stderr: {stderr}");
    assert!(
        stderr.contains(
            "systemctl --user is-enabled acporter.service failed: \
             reports \"disabled\", expected \"enabled\""
        ),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("enablement links may have changed and need operator verification"),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("; acporter.service is stopped"),
        "stderr: {stderr}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "enabled".to_owned())
    );
    assert_eq!(
        fs::read_to_string(fake.join("starts")).expect("the candidate start was recorded"),
        "start\n",
        "recovery issued a second start"
    );
    sandbox.assert_no_backups();
    println!(
        "INSTALL_RECORD | incomplete-recovery | start=skipped | active=inactive enabled=enabled"
    );
}

#[test]
#[ignore]
fn late_enable_failure_reports_mismatched_prior_state() {
    require_prerequisites();
    let sandbox = Sandbox::open();
    let exe = candidate();
    let version = version();
    set_prior(&sandbox, false, false);
    sandbox.sandbox_exec(false);
    let tag = format!("v{version}");
    let unit = packaged_unit().to_string_lossy().into_owned();
    let fake = sandbox.home.join("fake-bin");
    expect_clean(fs::create_dir_all(&fake), &fake);
    let shim = fake.join("systemctl");
    let ctl = systemctl_path();
    let enabled = fake.join("enabled");
    let starts = fake.join("starts");
    expect_clean(
        fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \"$*\" in\n\
                 '--user enable --no-reload acporter.service')\n\
                   {:?} \"$@\" || exit 2\n\
                   : > {:?}\n\
                   exit 1 ;;\n\
                 *\" start \"*)\n\
                   printf 'start\\n' >> {:?} ;;\n\
                 esac\nexec {:?} \"$@\"\n",
                ctl.display(),
                enabled.display(),
                starts.display(),
                ctl.display()
            ),
        ),
        &shim,
    );
    set_mode(&shim, 0o755);
    let mut command = sandbox.command(&exe, &["install", &tag, "--unit", &unit]);
    command.env("PATH", path_with(&fake));
    let output = command.output().expect("the installer runs");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(enabled.exists(), "the real enable command did not run");
    assert!(
        fs::symlink_metadata(sandbox.wants_link())
            .expect("the real enable created the persistent link")
            .file_type()
            .is_symlink(),
        "the persistent link is not a symlink"
    );
    assert!(stderr.contains("recovery incomplete"), "stderr: {stderr}");
    assert!(
        stderr.contains(
            "systemctl --user is-enabled acporter.service failed: \
             reports \"enabled\", expected \"disabled\""
        ),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("enablement links may have changed and need operator verification"),
        "stderr: {stderr}"
    );
    assert_eq!(fs::read(sandbox.bin()).unwrap(), wrapper_bytes(&exe));
    assert_eq!(
        fs::metadata(sandbox.bin()).unwrap().permissions().mode() & 0o7777,
        0o755
    );
    assert_eq!(fs::read(&sandbox.unit).unwrap(), previous_bytes());
    assert_eq!(
        fs::metadata(&sandbox.unit).unwrap().permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(
        sandbox.state(),
        ("inactive".to_owned(), "enabled".to_owned())
    );
    assert_eq!(
        fs::read_to_string(&starts).expect("the candidate start was recorded"),
        "start\n",
        "recovery issued a second start"
    );
    sandbox.assert_no_backups();
    println!(
        "INSTALL_RECORD | late-enable | prior=disabled/inactive | recovery=incomplete active=inactive enabled=enabled"
    );
}

/// `child.wait()` already consumed the status; stderr was captured at
/// spawn time through a pipe the caller reads after exit.
fn child_stderr(child: &mut std::process::Child) -> Vec<u8> {
    let mut stderr = child.stderr.take().expect("the installer stderr is piped");
    let mut buffer = Vec::new();
    std::io::Read::read_to_end(&mut stderr, &mut buffer).expect("the installer stderr is read");
    buffer
}
