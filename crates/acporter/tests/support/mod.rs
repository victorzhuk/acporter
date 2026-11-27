#![allow(dead_code)]

//! Harness for the daemon scenarios: the daemon process, a socket client,
//! registry fixture, and helpers around the user manager.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};

/// The peer argument that looks hostile and must reach the source verbatim.
pub const PEER_ARG: &str = "one arg with spaces; $(rm -rf /tmp/x) `echo hi` *";

/// The daemon's frame bound, mirrored from `ipc::MAX_FRAME` in the binary
/// crate, which integration tests cannot reach.
pub const MAX_FRAME: usize = 1 << 20;

const AWAIT: Duration = Duration::from_secs(30);

pub struct Daemon {
    /// Directory used as `XDG_RUNTIME_DIR`. A daemon launched with an explicit
    /// runtime path borrows it: dropping the daemon does not delete it.
    pub runtime: PathBuf,
    pub socket: PathBuf,
    child: Option<Child>,
    log: Arc<Mutex<Vec<u8>>>,
    owner: Option<tempfile::TempDir>,
    cleanup_units: Mutex<Vec<String>>,
    /// The launch-time extra pairs `command` replays for CLI children.
    env: Vec<(String, String)>,
}

#[derive(Debug)]
pub enum Reply {
    Ok(Value),
    Err { code: String, message: String },
    Timeout,
    Closed,
}

pub struct Client {
    stream: UnixStream,
    buf: Vec<u8>,
    next_id: u64,
    build: String,
}

impl Daemon {
    /// Starts the binary and waits up to 30 seconds for a status answer. The
    /// daemon runs against its own private runtime directory, which dies with
    /// the daemon.
    pub fn start(env_names: &[&str], env: &[(&str, &str)], args: &[&str]) -> Daemon {
        let dir = private_dir();
        let mut daemon = Daemon::launch(env_names, env, args, &[], Some(dir.path()));
        daemon.own(dir);
        daemon.await_ready();
        daemon
    }

    /// Same start without waiting: `prefix` runs before the binary. `None`
    /// leaves `XDG_RUNTIME_DIR` unset, so the daemon refuses to share a
    /// fallback runtime directory and exits; `Some(path)` targets an existing
    /// private directory and leaves its cleanup to the owner of that path.
    pub fn launch(
        env_names: &[&str],
        env: &[(&str, &str)],
        args: &[&str],
        prefix: &[&str],
        runtime: Option<&Path>,
    ) -> Daemon {
        Self::launch_with_config(env_names, env, args, prefix, runtime, "")
    }

    /// `launch` with registry text appended after the `[sources.peer]`
    /// table, so a scenario can add a `[telemetry]` section.
    pub fn launch_with_config(
        env_names: &[&str],
        env: &[(&str, &str)],
        args: &[&str],
        prefix: &[&str],
        runtime: Option<&Path>,
        extra_toml: &str,
    ) -> Daemon {
        let (dir, owner) = match runtime {
            Some(path) => (path.to_path_buf(), None),
            None => {
                let dir = private_dir();
                (dir.path().to_path_buf(), Some(dir))
            }
        };
        let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
        let peer = exe.with_file_name("acp_peer");
        assert!(
            peer.is_file(),
            "the peer fixture is missing at {}; build the workspace first",
            peer.display()
        );
        write_registry(&dir, env_names, extra_toml);
        link_manager_socket(&dir);

        let mut command = match prefix.first() {
            Some(first) => {
                let mut command = Command::new(first);
                command.args(&prefix[1..]);
                command.arg(&exe);
                command
            }
            None => Command::new(&exe),
        };
        if !args
            .first()
            .is_some_and(|arg| *arg == "daemon" || *arg == "gate")
        {
            command.arg("daemon");
        }
        command.args(args);
        let env_pairs: Vec<(String, String)> = env
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        apply_env(&mut command, &dir, runtime.is_some(), &env_pairs);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("the daemon process starts");
        let log = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&log);
        let mut pipe = child.stderr.take().expect("daemon stderr is piped");
        thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            while let Ok(read) = pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                if let Ok(mut text) = sink.lock() {
                    text.extend_from_slice(&chunk[..read]);
                }
            }
        });
        Daemon {
            socket: dir.join("acporter.sock"),
            runtime: dir,
            child: Some(child),
            log,
            owner,
            cleanup_units: Mutex::new(Vec::new()),
            env: env_pairs,
        }
    }

    /// The XDG state directory the daemon resolves under this runtime.
    pub fn state_dir(&self) -> PathBuf {
        self.runtime.join("state")
    }

    /// The telemetry history directory under the state directory.
    pub fn telemetry_dir(&self) -> PathBuf {
        self.state_dir().join("acporter/telemetry")
    }

    /// Builds `acporter <args...>` with the environment the daemon runs
    /// with: its runtime directory, config path, session bus, fixture token,
    /// and the launch-time extra pairs. Stdio is left to the caller.
    pub fn command(&self, args: &[&str]) -> Command {
        let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
        let mut command = Command::new(&exe);
        command.args(args);
        apply_env(&mut command, &self.runtime, true, &self.env);
        command
    }

    pub fn client(&self) -> Client {
        Client::connect(&self.socket).expect("the daemon socket accepts a client")
    }

    /// SIGKILL, then wait.
    pub fn stop(&mut self) -> Option<ExitStatus> {
        match self.child.take() {
            Some(mut child) => {
                let _ = child.kill();
                child.wait().ok()
            }
            None => None,
        }
    }

    pub fn poll_exit(&mut self) -> Option<ExitStatus> {
        self.child.as_mut()?.try_wait().ok().flatten()
    }

    /// Waits up to 30 seconds for a status answer. A `prefix` wrapper that
    /// exits on its own (such as `systemd-run` without `--pipe`) is fine as
    /// long as the daemon answers.
    pub fn await_ready(&mut self) {
        let deadline = Instant::now() + AWAIT;
        loop {
            let exited = self.poll_exit();
            if self.answers(Duration::from_secs(2)) {
                return;
            }
            if let Some(status) = exited {
                panic!("the daemon exited early ({status}): {}", self.log());
            }
            if Instant::now() >= deadline {
                panic!("the daemon did not answer within 30s: {}", self.log());
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn wait_exit(&mut self, deadline: Duration) -> Option<ExitStatus> {
        let end = Instant::now() + deadline;
        loop {
            if let Some(status) = self.poll_exit() {
                return Some(status);
            }
            if Instant::now() >= end {
                return None;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn log(&self) -> String {
        String::from_utf8_lossy(&self.log.lock().unwrap_or_else(|error| error.into_inner()))
            .into_owned()
    }

    /// Entry names of `<runtime>/acporter`. A listing error other than a
    /// missing directory fails the test: a silent empty list would let the
    /// drop sweep skip worker units.
    pub fn state_dirs(&self) -> Vec<String> {
        let mut names: Vec<String> = match fs::read_dir(self.runtime.join("acporter")) {
            Ok(entries) => entries
                .filter_map(|entry| entry.ok())
                .filter_map(|entry| entry.file_name().into_string().ok())
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => {
                let path = self.runtime.join("acporter");
                if thread::panicking() {
                    eprintln!("STATE_DIR_ERROR {}: {error}", path.display());
                    Vec::new()
                } else {
                    panic!(
                        "{}: cannot list the state directory: {error}",
                        path.display()
                    );
                }
            }
        };
        names.sort();
        names
    }

    /// Registers a unit for exact-name `systemctl --user stop` at drop time,
    /// panic included.
    pub fn cleanup_unit(&self, unit: &str) {
        self.cleanup_units
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(unit.to_string());
    }

    /// Adopts a scratch runtime directory the daemon was launched with: the
    /// directory must outlive the daemon and be removed with it.
    fn own(&mut self, dir: tempfile::TempDir) {
        self.owner = Some(dir);
    }

    fn answers(&self, budget: Duration) -> bool {
        match Client::connect(&self.socket) {
            Ok(mut client) => {
                matches!(client.call(status(&self.runtime), budget), Reply::Ok(_))
            }
            Err(_) => false,
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // A daemon that exited on its own (a lost racer, a refused second
        // start) owns no workers; the state directories of a shared runtime
        // belong to whichever daemon kept the socket.
        let kept_socket = self.child.is_some();
        self.stop();
        let mut units = self
            .cleanup_units
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .drain(..)
            .collect::<Vec<_>>();
        if kept_socket || self.owner.is_some() {
            for dir in self.state_dirs() {
                units.push(unit_name(&dir));
            }
        }
        for unit in units {
            stop_unit(&unit);
        }
    }
}

/// The environment of every `acporter` process the harness starts: a clean
/// slate, the manager sockets of the enclosing session, the fixture token,
/// and the launch-time pairs. A CLI child shares the daemon's runtime
/// directory only when it has one.
fn apply_env(command: &mut Command, dir: &Path, with_runtime: bool, env: &[(String, String)]) {
    command.env_clear();
    command.env("HOME", std::env::var_os("HOME").expect("HOME is not set"));
    command.env("PATH", std::env::var_os("PATH").expect("PATH is not set"));
    command.env("LANG", "C");
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        command.env("TMPDIR", tmpdir);
    }
    if with_runtime {
        command.env("XDG_RUNTIME_DIR", dir);
    }
    command.env("XDG_CONFIG_HOME", dir.join("xdg"));
    command.env("XDG_STATE_HOME", dir.join("state"));
    command.env("DBUS_SESSION_BUS_ADDRESS", session_bus());
    command.env("ACP_PEER_TOKEN", "s3cret");
    for (name, value) in env {
        command.env(name, value);
    }
}

impl Client {
    pub fn connect(socket: &Path) -> std::io::Result<Client> {
        let mut client = Client::raw(socket)?;
        client.handshake();
        Ok(client)
    }

    /// A client that speaks raw frames; the hello handshake is up to the
    /// caller, so refusal scenarios can drive the wire by hand.
    pub fn raw(socket: &Path) -> std::io::Result<Client> {
        Ok(Client {
            stream: UnixStream::connect(socket)?,
            buf: Vec::new(),
            next_id: 1,
            build: String::new(),
        })
    }

    fn handshake(&mut self) {
        self.send_raw(format!("{}\n", hello()).as_bytes());
        let reply = self
            .read_line(Duration::from_secs(5))
            .expect("the daemon answers the hello");
        let value: Value = serde_json::from_str(&reply).expect("the hello reply parses");
        let ok = value
            .get("ok")
            .unwrap_or_else(|| panic!("the daemon refuses the hello: {reply}"));
        assert_eq!(ok["revision"], 1, "IPC revision mismatch: {reply}");
        self.build = ok["build"]
            .as_str()
            .expect("the hello reply carries the build")
            .to_string();
    }

    /// The daemon build identity from the hello reply.
    pub fn build(&self) -> &str {
        &self.build
    }

    /// Adds a fresh `"id"`, writes the request, and returns the answer with
    /// that id. Progress, permission and decision frames are skipped; a
    /// spawn answer is claimed before it is returned, because the daemon
    /// reclaims an unclaimed session within seconds.
    pub fn call(&mut self, mut request: Value, deadline: Duration) -> Reply {
        let id = self.next_id;
        self.next_id += 1;
        request["id"] = json!(id);
        let workspace = request
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let end = Instant::now() + deadline;
        let line = format!("{request}\n");
        if self.stream.write_all(line.as_bytes()).is_err() {
            return Reply::Closed;
        }
        let _ = self.stream.flush();
        loop {
            let now = Instant::now();
            if now >= end {
                return Reply::Timeout;
            }
            match self.read_line(end - now) {
                Some(line) => {
                    let Ok(value) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if value.get("update").is_some()
                        || value.get("permission").is_some()
                        || value.get("action").is_some()
                        || value.get("observation").is_some()
                    {
                        continue;
                    }
                    if value.get("id").and_then(Value::as_u64) != Some(id) {
                        continue;
                    }
                    if let Some(ok) = value.get("ok") {
                        if let Some(handle) = ok.get("handle").and_then(Value::as_str) {
                            self.claim(handle, workspace.as_deref(), end);
                        }
                        return Reply::Ok(ok.clone());
                    }
                    if let Some(error) = value.get("error") {
                        return Reply::Err {
                            code: error["code"].as_str().unwrap_or_default().to_string(),
                            message: error["message"].as_str().unwrap_or_default().to_string(),
                        };
                    }
                }
                None => {
                    return if Instant::now() >= end {
                        Reply::Timeout
                    } else {
                        Reply::Closed
                    };
                }
            }
        }
    }

    fn claim(&mut self, handle: &str, workspace: Option<&str>, end: Instant) {
        let Some(workspace) = workspace else {
            panic!("a spawn answer without a workspace cannot claim {handle}");
        };
        let id = self.next_id;
        self.next_id += 1;
        let frame = json!({"id": id, "op": "claim", "cwd": workspace, "handle": handle});
        if self
            .stream
            .write_all(format!("{frame}\n").as_bytes())
            .is_err()
        {
            panic!("the claim of {handle} cannot be written");
        }
        let _ = self.stream.flush();
        loop {
            let now = Instant::now();
            if now >= end {
                panic!("the claim of {handle} never answered");
            }
            match self.read_line(end - now) {
                Some(line) => {
                    let Ok(value) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if value.get("update").is_some()
                        || value.get("permission").is_some()
                        || value.get("observation").is_some()
                    {
                        continue;
                    }
                    if value.get("id").and_then(Value::as_u64) == Some(id) {
                        assert!(
                            value.get("ok").is_some(),
                            "the claim of {handle} failed: {value}"
                        );
                        return;
                    }
                }
                None => panic!("the daemon closed the connection during the claim of {handle}"),
            }
        }
    }

    pub fn send_raw(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes);
        let _ = self.stream.flush();
    }

    pub fn read_line(&mut self, deadline: Duration) -> Option<String> {
        let end = Instant::now() + deadline;
        loop {
            if let Some(position) = self.buf.iter().position(|byte| *byte == b'\n') {
                let mut line: Vec<u8> = self.buf.drain(..=position).collect();
                line.pop();
                return Some(String::from_utf8_lossy(&line).into_owned());
            }
            let now = Instant::now();
            if now >= end {
                return None;
            }
            self.stream
                .set_read_timeout(Some((end - now).min(Duration::from_secs(1))))
                .ok();
            let mut chunk = [0u8; 8192];
            match self.stream.read(&mut chunk) {
                Ok(0) => return None,
                Ok(read) => self.buf.extend_from_slice(&chunk[..read]),
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => return None,
            }
        }
    }
}

pub fn status(cwd: &Path) -> Value {
    json!({"id": 0, "op": "status", "cwd": cwd.to_string_lossy()})
}

pub fn status_of(cwd: &Path, handle: &str) -> Value {
    json!({"id": 0, "op": "status", "cwd": cwd.to_string_lossy(), "handle": handle})
}

pub fn spawn(cwd: &Path, source: &str, prompt: &str) -> Value {
    json!({"id": 0, "op": "spawn", "cwd": cwd.to_string_lossy(), "source": source, "prompt": prompt})
}

pub fn send(cwd: &Path, handle: &str, prompt: &str) -> Value {
    json!({"id": 0, "op": "send", "cwd": cwd.to_string_lossy(), "handle": handle, "prompt": prompt})
}

pub fn close(cwd: &Path, handle: &str) -> Value {
    json!({"id": 0, "op": "close", "cwd": cwd.to_string_lossy(), "handle": handle})
}

/// The client hello announcing the one IPC revision the harness speaks.
pub fn hello() -> Value {
    json!({"op": "hello", "versions": [1]})
}

/// A claim taking ownership of a spawn result; `call` overwrites the id.
pub fn claim(cwd: &Path, handle: &str) -> Value {
    json!({"id": 0, "op": "claim", "cwd": cwd.to_string_lossy(), "handle": handle})
}

/// A decision for one pending action; `None` cancels the request.
pub fn decision(id: u64, action: &str, option: Option<&str>) -> Value {
    let decision = match option {
        Some(option) => json!({ "option": option }),
        None => json!("cancel"),
    };
    json!({"id": id, "op": "decision", "action": action, "decision": decision})
}

/// `{"id":N,"op":"cancel"}`; the daemon never answers this frame.
pub fn cancel_op(id: u64) -> Value {
    json!({"id": id, "op": "cancel"})
}

/// A snapshot request over the whole daemon or one workspace.
pub fn snapshot(cwd: Option<&Path>) -> Value {
    let mut frame = json!({"id": 0, "op": "snapshot"});
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd.to_string_lossy());
    }
    frame
}

/// An observation stream request; the daemon answers with observation
/// frames and never a terminal one.
pub fn observe(cwd: Option<&Path>) -> Value {
    let mut frame = json!({"id": 0, "op": "observe"});
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd.to_string_lossy());
    }
    frame
}

/// A paged history request; `cursor` continues a previous page and refuses
/// any window field.
pub fn history(
    cwd: Option<&Path>,
    source: Option<&str>,
    from: Option<u64>,
    to: Option<u64>,
    cursor: Option<&str>,
    limit: Option<u64>,
) -> Value {
    let mut frame = json!({"id": 0, "op": "history"});
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd.to_string_lossy());
    }
    if let Some(source) = source {
        frame["source"] = json!(source);
    }
    if let Some(from) = from {
        frame["from"] = json!(from);
    }
    if let Some(to) = to {
        frame["to"] = json!(to);
    }
    if let Some(cursor) = cursor {
        frame["cursor"] = json!(cursor);
    }
    if let Some(limit) = limit {
        frame["limit"] = json!(limit);
    }
    frame
}

/// `systemctl --user show` of one unit as `Key=Value` pairs.
pub fn unit(name: &str) -> BTreeMap<String, String> {
    let output = Command::new("systemctl")
        .args(["--user", "show", "--no-pager", name])
        .output()
        .expect("systemctl --user show runs");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

pub fn unit_name(state_dir: &str) -> String {
    format!("acporter-w-{state_dir}.service")
}

/// `/sys/fs/cgroup` joined with the unit's `ControlGroup`.
pub fn cgroup_dir(name: &str) -> Option<PathBuf> {
    let control_group = unit(name).get("ControlGroup").cloned()?;
    if control_group.is_empty() {
        return None;
    }
    Some(PathBuf::from(format!("/sys/fs/cgroup{control_group}")))
}

/// Sleeps 20 ms between calls until `condition` is true or the deadline passes.
pub fn wait_until(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + deadline;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// `systemctl --user stop` then `reset-failed` of one unit.
pub fn stop_unit(name: &str) {
    let _ = Command::new("systemctl")
        .args(["--user", "stop", name])
        .output();
    let _ = Command::new("systemctl")
        .args(["--user", "reset-failed", name])
        .output();
}

static PARKED_SEQ: AtomicUsize = AtomicUsize::new(0);

/// A transient unit named like a daemon worker, parked on `acporter gate`:
/// the gate reads EOF and exits, and `RemainAfterExit` keeps the unit active
/// and owned until it is unparked. A bound unit also carries a helper unit,
/// because a manual stop of a `RefuseManualStop` unit is refused and this
/// systemd refuses runtime property changes, so the refusal cannot be
/// lifted; stopping the helper pulls the parked unit down. Dropping the
/// value unparks the unit.
pub struct Parked {
    unit: String,
    helper: Option<String>,
}

impl std::ops::Deref for Parked {
    type Target = str;

    fn deref(&self) -> &str {
        &self.unit
    }
}

impl Drop for Parked {
    fn drop(&mut self) {
        unpark_worker_unit(self.helper.as_deref(), &self.unit);
        let mut names: Vec<&str> = vec![&self.unit];
        names.extend(self.helper.as_deref());
        wait_until(Duration::from_secs(10), || {
            names
                .iter()
                .all(|name| unit(name)["ActiveState"] != "active")
        });
        let leftovers: Vec<String> = names
            .iter()
            .filter(|name| unit(name)["ActiveState"] == "active")
            .map(|name| (*name).to_string())
            .collect();
        for name in &leftovers {
            println!("LEFTOVER_UNIT {name}");
        }
        if !thread::panicking() {
            assert!(leftovers.is_empty(), "LEFTOVER_UNIT {:?}", leftovers);
        }
    }
}

/// Starts a unit the daemon reclaims as its own, carrying `-p` properties.
/// The unit binds to a helper unit, so a `RefuseManualStop` refusal can be
/// lifted by stopping the helper: this manager refuses runtime property
/// changes, so the refusal itself cannot be lifted. The cleanup guard exists
/// before any unit starts, so a failed start cannot leave either behind.
/// Dropping the value unparks the unit.
pub fn parked_worker_unit(properties: &[&str]) -> Parked {
    let id = parked_id();
    let unit = format!("acporter-w-{id}.service");
    let helper = format!("acporter-helper-{id}.service");
    let mut bound = vec![
        "RemainAfterExit=yes".to_string(),
        format!("BindsTo={helper}"),
    ];
    bound.extend(properties.iter().map(|property| property.to_string()));
    let bound: Vec<&str> = bound.iter().map(String::as_str).collect();
    let parked = Parked {
        unit,
        helper: Some(helper.clone()),
    };
    run_parked_unit(&helper, &["RemainAfterExit=yes"]);
    run_parked_unit(&parked.unit, &bound);
    parked
}

/// A bare worker-named parked unit, for cases that only need the unit to
/// exist and stay active. The guard stops the unit on drop.
pub fn parked_bare_unit() -> Parked {
    let id = parked_id();
    let unit = format!("acporter-w-{id}.service");
    let parked = Parked { unit, helper: None };
    run_parked_unit(&parked.unit, &["RemainAfterExit=yes"]);
    parked
}

fn parked_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("the clock works")
        .as_nanos() as u64;
    let seq = PARKED_SEQ.fetch_add(1, Ordering::SeqCst) as u32;
    format!("{:08x}{:016x}{:08x}", std::process::id(), nanos, seq)
}

fn run_parked_unit(name: &str, properties: &[&str]) {
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let mut command = Command::new("systemd-run");
    command
        .args(["--user", "--quiet"])
        .arg(format!("--unit={name}"));
    for property in properties {
        command.args(["-p", property]);
    }
    let output = command
        .arg("--")
        .arg(&exe)
        .args(["gate", "--", "true"])
        .output()
        .expect("systemd-run runs");
    assert!(
        output.status.success(),
        "the parked unit did not start: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Stops the helper so the bound parked unit is pulled down, then stops the
/// parked unit itself in case the binding did not. A guard without a helper
/// only stops its own unit.
fn unpark_worker_unit(helper: Option<&str>, unit: &str) {
    if let Some(helper) = helper {
        stop_unit(helper);
    }
    stop_unit(unit);
}

/// A private 0700 scratch directory; `mkdir` applies the umask, so the mode is
/// set explicitly after creation.
pub fn private_dir() -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix("acporter-dtest-")
        .tempdir()
        .expect("a temporary directory is created");
    set_mode(dir.path(), 0o700);
    dir
}

/// The test process session bus address, or the well-known path under its
/// runtime directory.
pub fn session_bus() -> String {
    if let Some(address) = std::env::var_os("DBUS_SESSION_BUS_ADDRESS") {
        return address.to_string_lossy().into_owned();
    }
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").expect("no session bus");
    format!("unix:path={}/bus", PathBuf::from(runtime).display())
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .unwrap_or_else(|error| panic!("{}: cannot set mode: {error}", path.display()));
}

/// The daemon's runtime directory holds no manager sockets of its own, so
/// `systemctl --user` and `systemd-run --user` inside it cannot use the local
/// transport and refuse the bus fallback. Link the enclosing manager's
/// sockets in; under the disposable wrapper that is the nested manager,
/// otherwise the live one.
fn link_manager_socket(runtime: &Path) {
    let local = runtime.join("systemd");
    if local.join("private").exists() {
        return;
    }
    let Some(outside) = std::env::var_os("XDG_RUNTIME_DIR") else {
        return;
    };
    let outside = PathBuf::from(outside).join("systemd");
    if !outside.is_dir() {
        return;
    }
    let _ = fs::create_dir(&local);
    for name in ["private", "io.systemd.Manager"] {
        let source = outside.join(name);
        if source.exists() {
            let _ = std::os::unix::fs::symlink(&source, local.join(name));
        }
    }
}

fn write_registry(runtime: &Path, env_names: &[&str], extra_toml: &str) {
    let xdg = runtime.join("xdg");
    let config_dir = xdg.join("acporter");
    fs::create_dir_all(&xdg).expect("the config directory is created");
    fs::create_dir_all(&config_dir).expect("the registry directory is created");
    set_mode(&xdg, 0o700);
    set_mode(&config_dir, 0o700);
    let peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    let mut names = vec!["ACP_PEER_TOKEN".to_string()];
    names.extend(env_names.iter().map(|name| name.to_string()));
    let env = names
        .iter()
        .map(|name| format!("{name:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut config = format!(
        "[sources.peer]\ncommand = {:?}\nargs = [{:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [{env}]\n",
        peer.to_string_lossy(),
        PEER_ARG,
    );
    config.push_str(extra_toml);
    let path = config_dir.join("config.toml");
    fs::write(&path, config).expect("the registry config is written");
    set_mode(&path, 0o600);
}
