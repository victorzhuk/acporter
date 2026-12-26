#![allow(dead_code)]

//! Harness for the daemon scenarios: the daemon process, a socket client,
//! registry fixture, and helpers around the user manager.

pub mod omp_mesh;

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};

/// The peer argument that looks hostile and must reach the source verbatim.
pub const PEER_ARG: &str = "one arg with spaces; $(rm -rf /tmp/x) `echo hi` *";

/// The daemon's frame bound.
pub const MAX_FRAME: usize = acporter_client::ipc::MAX_FRAME;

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
        let exe = tested_exe();
        Self::launch_exe(&exe, env_names, env, args, prefix, runtime, extra_toml)
    }

    /// `launch_with_config` against an explicit executable, so a scenario
    /// can drive the stripped release binary.
    pub fn launch_exe(
        exe: &Path,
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
        let peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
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
                command.arg(exe);
                command
            }
            None => Command::new(exe),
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
        let exe = tested_exe();
        let mut command = Command::new(&exe);
        command.args(args);
        apply_env(&mut command, &self.runtime, true, &self.env);
        command
    }

    /// Builds `<exe> <args...>` with the same environment `command` gives
    /// the binary, so a scenario can drive another build of it.
    pub fn command_exe(&self, exe: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(exe);
        command.args(args);
        apply_env(&mut command, &self.runtime, true, &self.env);
        command
    }

    pub fn client(&self) -> Client {
        Client::connect(&self.socket).expect("the daemon socket accepts a client")
    }

    /// The catalog listing reply scoped to `fleet`.
    pub fn agents_in(&self, fleet: &str) -> Reply {
        self.client().call(agents_in(fleet), AWAIT)
    }

    /// The reply of one fleet-scoped agent spawn with an optional source
    /// pin; a successful spawn is claimed by `call`.
    pub fn spawn_agent_in(
        &self,
        cwd: &Path,
        agent: &str,
        pin: Option<&str>,
        fleet: Option<&str>,
        prompt: &str,
    ) -> Reply {
        self.client()
            .call(spawn_agent_in(cwd, agent, pin, fleet, prompt), AWAIT)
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

    /// SIGTERM, then wait: the daemon's graceful signal path.
    pub fn terminate(&mut self) -> Option<ExitStatus> {
        match self.child.as_mut() {
            Some(child) => {
                let _ = unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
            }
            None => return None,
        }
        let mut child = self.child.take()?;
        child.wait().ok()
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
    /// that id. Session, progress, permission and decision frames are skipped; a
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
                        || value.get("session").is_some()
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
                        || value.get("session").is_some()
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

/// An agent spawn naming one catalog agent, with an optional source pin.
pub fn spawn_agent(cwd: &Path, agent: &str, source: Option<&str>, prompt: &str) -> Value {
    let mut frame = json!({
        "id": 0,
        "op": "spawn",
        "cwd": cwd.to_string_lossy(),
        "agent": agent,
        "prompt": prompt,
    });
    if let Some(source) = source {
        frame["source"] = json!(source);
    }
    frame
}

/// The catalog listing request scoped to one fleet.
pub fn agents_in(fleet: &str) -> Value {
    json!({"id": 0, "op": "agents", "fleet": fleet})
}

/// An agent spawn scoped to one fleet, with an optional source pin.
pub fn spawn_agent_in(
    cwd: &Path,
    agent: &str,
    pin: Option<&str>,
    fleet: Option<&str>,
    prompt: &str,
) -> Value {
    let mut frame = spawn_agent(cwd, agent, pin, prompt);
    if let Some(fleet) = fleet {
        frame["fleet"] = json!(fleet);
    }
    frame
}

/// The catalog listing request.
pub fn agents() -> Value {
    json!({"id": 0, "op": "agents"})
}

pub fn send(cwd: &Path, handle: &str, prompt: &str) -> Value {
    json!({"id": 0, "op": "send", "cwd": cwd.to_string_lossy(), "handle": handle, "prompt": prompt})
}

pub fn close(cwd: &Path, handle: &str) -> Value {
    json!({"id": 0, "op": "close", "cwd": cwd.to_string_lossy(), "handle": handle})
}

/// A worker-addressed interrupt of the snapshot id's current turn.
pub fn interrupt(cwd: &Path, worker: u64) -> Value {
    json!({"id": 0, "op": "interrupt", "cwd": cwd.to_string_lossy(), "worker": worker})
}

/// A worker-addressed close of the snapshot id.
pub fn kill(cwd: &Path, worker: u64) -> Value {
    json!({"id": 0, "op": "kill", "cwd": cwd.to_string_lossy(), "worker": worker})
}

/// A worker-addressed turn on the snapshot id.
pub fn message(cwd: &Path, worker: u64, prompt: &str) -> Value {
    json!({"id": 0, "op": "message", "cwd": cwd.to_string_lossy(), "worker": worker, "prompt": prompt})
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
    let exe = tested_exe();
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

/// One half of a pseudo-terminal pair that drives a child: the child runs in
/// its own session with the slave as its controlling terminal, and the
/// master collects every byte the child writes. A split spawn puts the
/// child's stdout on a second pair whose master closes on its own, while
/// the input pair stays the controlling terminal.
pub struct Pty {
    master: Option<fs::File>,
    out_master: Option<fs::File>,
    reader_live: Arc<AtomicBool>,
    slave: RawFd,
    out_slave: Option<RawFd>,
    child: Option<Child>,
    output: Arc<Mutex<Vec<u8>>>,
    reader: Option<thread::JoinHandle<()>>,
    original: libc::termios,
}

/// Marks a raw descriptor close-on-exec, so no child of the harness
/// inherits it. The command runner dups the child's three standard
/// descriptors onto 0, 1 and 2, which clears the flag there, while every
/// other descriptor disappears at exec.
fn cloexec(fd: RawFd) {
    // SAFETY: `fd` is a valid descriptor owned by the calling thread.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    assert!(flags >= 0, "the descriptor flags are read");
    // SAFETY: `fd` is a valid descriptor owned by the calling thread.
    let set = unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
    assert_eq!(set, 0, "the descriptor is marked close-on-exec");
}

/// Duplicates a descriptor into an owned `Stdio` for the child.
fn dup_stdio(fd: RawFd) -> Stdio {
    // SAFETY: `dup` creates a fresh descriptor or fails; nothing else owns it.
    let copy = unsafe { libc::dup(fd) };
    assert!(copy >= 0, "a slave descriptor is duplicated for the child");
    cloexec(copy);
    // SAFETY: the duplicate is owned by the returned `Stdio` from here on.
    unsafe { Stdio::from_raw_fd(copy) }
}

impl Pty {
    pub fn spawn(command: &mut Command, cols: u16, rows: u16) -> Pty {
        Self::spawn_pty(command, cols, rows, None, false)
    }

    /// Spawns the command with its stderr on the slave of `stderr`, so a
    /// failing child keeps a readable diagnostic channel.
    pub fn spawn_with_stderr(command: &mut Command, cols: u16, rows: u16, stderr: &Pty) -> Pty {
        Self::spawn_pty(command, cols, rows, Some(stderr.slave), false)
    }

    /// Spawns the command with stdin on one pair and stdout on a second
    /// pair, both at the given size, and its stderr on the slave of
    /// `stderr`. The input pair stays the controlling terminal, so keys,
    /// raw mode and cursor replies follow it, while `close_output_master`
    /// faults the child's writes without touching the input terminal.
    pub fn spawn_split(command: &mut Command, cols: u16, rows: u16, stderr: &Pty) -> Pty {
        Self::spawn_pty(command, cols, rows, Some(stderr.slave), true)
    }

    fn spawn_pty(
        command: &mut Command,
        cols: u16,
        rows: u16,
        stderr_slave: Option<RawFd>,
        split: bool,
    ) -> Pty {
        let mut master_fd = 0;
        let mut slave_fd = 0;
        // SAFETY: both descriptors are freshly created for this struct; the
        // name, termios and window-size arguments are null or plain data.
        let opened = unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
            )
        };
        assert_eq!(opened, 0, "a pseudo-terminal pair is created");
        cloexec(master_fd);
        cloexec(slave_fd);
        let mut out_master_fd = master_fd;
        let mut out_slave_fd = slave_fd;
        if split {
            let mut output_master = 0;
            let mut output_slave = 0;
            // SAFETY: both descriptors are freshly created for this struct;
            // the name, termios and window-size arguments are null or plain
            // data.
            let opened = unsafe {
                libc::openpty(
                    &mut output_master,
                    &mut output_slave,
                    std::ptr::null_mut(),
                    std::ptr::null(),
                    std::ptr::null(),
                )
            };
            assert_eq!(opened, 0, "a second pseudo-terminal pair is created");
            cloexec(output_master);
            cloexec(output_slave);
            out_master_fd = output_master;
            out_slave_fd = output_slave;
        }
        // SAFETY: each duplicate belongs to the reader thread, which uses
        // it only through `libc::read` and `libc::write` and closes both
        // descriptors itself when it exits.
        let read_fd = unsafe { libc::dup(out_master_fd) };
        assert!(
            read_fd >= 0,
            "the master descriptor is duplicated for the reader"
        );
        cloexec(read_fd);
        let reply_fd = unsafe { libc::dup(master_fd) };
        assert!(
            reply_fd >= 0,
            "the master descriptor is duplicated for replies"
        );
        cloexec(reply_fd);
        let size = libc::winsize {
            ws_col: cols,
            ws_row: rows,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: `master_fd` is a valid descriptor and `size` is plain data.
        let sized = unsafe { libc::ioctl(master_fd, libc::TIOCSWINSZ, &size) };
        assert_eq!(sized, 0, "the terminal is sized to {cols}x{rows}");
        if split {
            // SAFETY: `out_master_fd` is a valid descriptor and `size` is
            // plain data.
            let sized = unsafe { libc::ioctl(out_master_fd, libc::TIOCSWINSZ, &size) };
            assert_eq!(sized, 0, "the output terminal is sized to {cols}x{rows}");
        }
        let mut original: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: `slave_fd` is a valid descriptor and the target is a whole
        // `termios` value.
        let probed = unsafe { libc::tcgetattr(slave_fd, &mut original) };
        assert_eq!(probed, 0, "the settings before the child are captured");
        let program = command.get_program().to_os_string();
        let arguments: Vec<_> = command.get_args().map(|arg| arg.to_os_string()).collect();
        let directory = command.get_current_dir().map(PathBuf::from);
        let mut wrapped = Command::new("setsid");
        // `-w` would make setsid fork and wait, so the child pid would name
        // the wrapper and never the board; plain `-c` execs in place because
        // a spawned child is never a process group leader.
        wrapped.arg("-c").arg(&program).args(&arguments);
        if let Some(directory) = directory {
            wrapped.current_dir(directory);
        }
        // The callers build their commands with a cleared environment, so
        // the pairs below are the whole child environment.
        wrapped.env_clear();
        for (name, value) in command.get_envs() {
            match value {
                Some(value) => {
                    wrapped.env(name, value);
                }
                None => {
                    wrapped.env_remove(name);
                }
            }
        }
        wrapped
            .stdin(dup_stdio(slave_fd))
            .stdout(dup_stdio(out_slave_fd))
            .stderr(dup_stdio(stderr_slave.unwrap_or(slave_fd)));
        let child = wrapped.spawn().expect("the child starts under setsid");
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&output);
        let reader_live = Arc::new(AtomicBool::new(true));
        let awake = Arc::clone(&reader_live);
        let reader = thread::spawn(move || {
            let mut chunk = [0u8; 8192];
            loop {
                if !awake.load(Ordering::Relaxed) {
                    break;
                }
                // The bounded poll keeps the blocked window short, so the
                // reader observes the stop flag and releases its own
                // duplicates soon after `close_master` or
                // `close_output_master`, which completes the master-side
                // teardown.
                let mut waited = [libc::pollfd {
                    fd: read_fd,
                    events: libc::POLLIN,
                    revents: 0,
                }];
                // SAFETY: `read_fd` serves this thread alone for its whole
                // life; the poll list is local.
                let ready = unsafe { libc::poll(waited.as_mut_ptr(), 1, 50) };
                if ready < 0 {
                    if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
                if waited[0].revents & libc::POLLNVAL != 0 {
                    break;
                }
                if ready == 0 {
                    continue;
                }
                // SAFETY: `read_fd` serves this thread alone for its whole
                // life; the buffer is local.
                let read = unsafe { libc::read(read_fd, chunk.as_mut_ptr().cast(), chunk.len()) };
                if read <= 0 {
                    break;
                }
                let read = read as usize;
                if chunk[..read].windows(4).any(|part| part == b"\x1b[6n") {
                    // The board asks for the cursor position; the fake
                    // terminal answers with the home cell on the input
                    // master, as a real terminal would: the reply rides
                    // stdin even when stdout is a separate pair.
                    let reply = b"\x1b[1;1R";
                    let mut written = 0usize;
                    while written < reply.len() {
                        // SAFETY: `reply_fd` serves this thread alone for
                        // its whole life.
                        let n = unsafe {
                            libc::write(
                                reply_fd,
                                reply[written..].as_ptr().cast(),
                                reply.len() - written,
                            )
                        };
                        if n <= 0 {
                            break;
                        }
                        written += n as usize;
                    }
                }
                if let Ok(mut bytes) = sink.lock() {
                    bytes.extend_from_slice(&chunk[..read]);
                }
            }
            // The reader owns both descriptors for its whole life and no
            // other thread closes them, so this single exit point avoids a
            // close race with a blocked poll or read.
            // SAFETY: each descriptor is closed exactly once, here and
            // nowhere else.
            unsafe {
                libc::close(read_fd);
                libc::close(reply_fd);
            }
        });
        Pty {
            // SAFETY: the input master descriptor is owned by the returned
            // file.
            master: Some(unsafe { fs::File::from_raw_fd(master_fd) }),
            out_master: if split {
                // SAFETY: the output master descriptor is owned by the
                // returned file.
                Some(unsafe { fs::File::from_raw_fd(out_master_fd) })
            } else {
                None
            },
            reader_live,
            slave: slave_fd,
            out_slave: if split { Some(out_slave_fd) } else { None },
            child: Some(child),
            output,
            reader: Some(reader),
            original,
        }
    }

    pub fn resize(&self, cols: u16, rows: u16) {
        let size = libc::winsize {
            ws_col: cols,
            ws_row: rows,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let master = self
            .master
            .as_ref()
            .expect("the master stays open while resizing");
        // SAFETY: `master` is a valid descriptor and `size` is plain data.
        let sized = unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size) };
        assert_eq!(sized, 0, "the terminal is resized to {cols}x{rows}");
        if let Some(out_master) = self.out_master.as_ref() {
            // SAFETY: `out_master` is a valid descriptor and `size` is
            // plain data.
            let sized = unsafe { libc::ioctl(out_master.as_raw_fd(), libc::TIOCSWINSZ, &size) };
            assert_eq!(sized, 0, "the output terminal is resized to {cols}x{rows}");
        }
    }

    /// Closes the master side: the child sees end of file or errors on its
    /// terminal, and the reader thread ends once its bounded poll observes
    /// the flag and releases its own duplicates.
    pub fn close_master(&mut self) {
        self.reader_live.store(false, Ordering::Relaxed);
        self.master = None;
        self.out_master = None;
    }

    /// Closes only the output master of a split spawn: the child's writes
    /// to its stdout fail while its input terminal stays alive, and the
    /// reader exits within its bounded poll.
    pub fn close_output_master(&mut self) {
        self.reader_live.store(false, Ordering::Relaxed);
        self.out_master = None;
    }

    /// Every byte the child has written so far.
    pub fn output(&self) -> Vec<u8> {
        self.output
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn send(&self, bytes: &[u8]) {
        let mut master = self
            .master
            .as_ref()
            .expect("the master stays open while sending");
        master
            .write_all(bytes)
            .expect("the bytes reach the terminal");
    }

    pub fn wait(&mut self, deadline: Duration) -> Option<ExitStatus> {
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

    fn poll_exit(&mut self) -> Option<ExitStatus> {
        self.child.as_mut()?.try_wait().ok().flatten()
    }

    /// The settings of the slave side, which survive the child.
    pub fn termios(&self) -> libc::termios {
        self.try_termios().expect("the slave descriptor answers")
    }

    /// The settings captured before the child started.
    pub fn original_termios(&self) -> libc::termios {
        self.original
    }

    fn try_termios(&self) -> Option<libc::termios> {
        let mut termios: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: `slave` is a valid descriptor and the target is a whole
        // `termios` value.
        let probed = unsafe { libc::tcgetattr(self.slave, &mut termios) };
        (probed == 0).then_some(termios)
    }
}

impl Drop for Pty {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            // The child leads a fresh session, so the negative pid reaches
            // its whole group; the direct kill stays as the plain fallback.
            // SAFETY: signals take no pointers and the pid belongs to this
            // struct's own child.
            let _ = unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
            let _ = child.kill();
            let _ = child.wait();
        }
        self.reader_live.store(false, Ordering::Relaxed);
        self.master = None;
        self.out_master = None;
        // SAFETY: the retained slave descriptors are closed exactly once
        // here, after the child is reaped and before the join, so the
        // reader sees the end of the terminal.
        unsafe { libc::close(self.slave) };
        if let Some(out_slave) = self.out_slave.take() {
            // SAFETY: the retained output slave descriptor is closed
            // exactly once here.
            unsafe { libc::close(out_slave) };
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

#[derive(Clone)]
enum EscapeState {
    Ground,
    Escape,
    Csi(bool, Vec<u8>),
    Osc,
    OscSlash,
    Charset,
}

/// A minimal terminal emulator over the bytes a child wrote: two grids, the
/// cursor, and the escapes the board's renderer emits.
pub struct Screen {
    cols: usize,
    rows: usize,
    main: Vec<Vec<char>>,
    alt: Vec<Vec<char>>,
    alt_active: bool,
    cursor: (usize, usize),
    saved: (usize, usize),
    escape: EscapeState,
    seen: usize,
    carry: Vec<u8>,
}

impl Screen {
    pub fn new(cols: u16, rows: u16) -> Self {
        let cols = usize::from(cols);
        let rows = usize::from(rows);
        Self {
            cols,
            rows,
            main: vec![vec![' '; cols]; rows],
            alt: vec![vec![' '; cols]; rows],
            alt_active: false,
            cursor: (0, 0),
            saved: (0, 0),
            escape: EscapeState::Ground,
            seen: 0,
            carry: Vec::new(),
        }
    }

    /// Feeds every byte the child wrote since the last poll.
    pub fn poll(&mut self, pty: &Pty) {
        let bytes = pty.output();
        if bytes.len() > self.seen {
            self.carry.extend_from_slice(&bytes[self.seen..]);
            self.seen = bytes.len();
            self.feed();
        }
    }

    pub fn resize(&mut self, cols: u16, rows: u16) {
        self.cols = usize::from(cols);
        self.rows = usize::from(rows);
        for grid in [&mut self.main, &mut self.alt] {
            grid.truncate(self.rows);
            while grid.len() < self.rows {
                grid.push(vec![' '; self.cols]);
            }
            for row in grid.iter_mut() {
                row.truncate(self.cols);
                while row.len() < self.cols {
                    row.push(' ');
                }
            }
        }
        self.cursor.0 = self.cursor.0.min(self.rows - 1);
        self.cursor.1 = self.cursor.1.min(self.cols - 1);
    }

    /// The visible rows with trailing blanks trimmed and empty bottom rows
    /// dropped.
    pub fn lines(&self) -> Vec<String> {
        let grid = if self.alt_active {
            &self.alt
        } else {
            &self.main
        };
        let mut lines: Vec<String> = grid
            .iter()
            .map(|row| row.iter().collect::<String>().trim_end().to_owned())
            .collect();
        while lines.last().is_some_and(|line| line.is_empty()) {
            lines.pop();
        }
        lines
    }

    pub fn text(&self) -> String {
        self.lines().join("\n")
    }

    fn grid(&mut self) -> &mut Vec<Vec<char>> {
        if self.alt_active {
            &mut self.alt
        } else {
            &mut self.main
        }
    }

    fn feed(&mut self) {
        let mut index = 0;
        while index < self.carry.len() {
            let byte = self.carry[index];
            match std::mem::replace(&mut self.escape, EscapeState::Ground) {
                EscapeState::Ground => match byte {
                    0x1b => {
                        self.escape = EscapeState::Escape;
                        index += 1;
                    }
                    b'\r' => {
                        self.cursor.1 = 0;
                        index += 1;
                    }
                    b'\n' => {
                        self.line_feed();
                        index += 1;
                    }
                    0x08 => {
                        self.cursor.1 = self.cursor.1.saturating_sub(1);
                        index += 1;
                    }
                    0x00..=0x1f | 0x7f => {
                        index += 1;
                    }
                    _ if byte < 0x80 => {
                        self.put(byte as char);
                        index += 1;
                    }
                    _ => match self.decode_char(index) {
                        Some((c, len)) => {
                            self.put(c);
                            index += len;
                        }
                        None => break,
                    },
                },
                EscapeState::Escape => {
                    index += 1;
                    match byte {
                        b'[' => self.escape = EscapeState::Csi(false, Vec::new()),
                        b']' => self.escape = EscapeState::Osc,
                        b'(' | b')' => self.escape = EscapeState::Charset,
                        _ => {}
                    }
                }
                EscapeState::Csi(private, params) => {
                    index += 1;
                    match byte {
                        b'?' if params.is_empty() => {
                            self.escape = EscapeState::Csi(true, params);
                        }
                        0x30..=0x3f => {
                            let mut params = params;
                            params.push(byte);
                            self.escape = EscapeState::Csi(private, params);
                        }
                        0x40..=0x7e => {
                            let text = String::from_utf8_lossy(&params).into_owned();
                            self.csi(private, &text, byte as char);
                        }
                        _ => self.escape = EscapeState::Csi(private, params),
                    }
                }
                EscapeState::Osc => {
                    index += 1;
                    if byte == 0x1b {
                        self.escape = EscapeState::OscSlash;
                    } else if byte != 0x07 {
                        self.escape = EscapeState::Osc;
                    }
                }
                EscapeState::OscSlash | EscapeState::Charset => {
                    index += 1;
                }
            }
        }
        self.carry.drain(..index);
    }

    fn decode_char(&self, start: usize) -> Option<(char, usize)> {
        let bytes = self.carry.get(start..)?;
        let len = match bytes.first()? {
            0xc0..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf7 => 4,
            _ => return Some(('\u{fffd}', 1)),
        };
        if bytes.len() < len {
            return None;
        }
        match std::str::from_utf8(&bytes[..len]) {
            Ok(text) => text.chars().next().map(|c| (c, len)),
            Err(_) => Some(('\u{fffd}', 1)),
        }
    }

    fn put(&mut self, c: char) {
        let (row, col) = self.advance();
        self.grid()[row][col] = c;
    }

    fn advance(&mut self) -> (usize, usize) {
        let (mut row, mut col) = self.cursor;
        if col >= self.cols {
            col = 0;
            row += 1;
            if row >= self.rows {
                self.scroll();
                row = self.rows - 1;
            }
        }
        self.cursor = (row, col + 1);
        (row, col)
    }

    fn line_feed(&mut self) {
        self.cursor.0 += 1;
        if self.cursor.0 >= self.rows {
            self.scroll();
            self.cursor.0 = self.rows - 1;
        }
    }

    fn scroll(&mut self) {
        let cols = self.cols;
        let grid = self.grid();
        grid.remove(0);
        grid.push(vec![' '; cols]);
    }

    fn switch_alt(&mut self, enter: bool) {
        self.alt_active = enter;
        let grid = self.grid();
        for cells in grid.iter_mut() {
            for cell in cells {
                *cell = ' ';
            }
        }
        self.cursor = (0, 0);
    }

    fn csi(&mut self, private: bool, params: &str, final_byte: char) {
        if private && (final_byte == 'h' || final_byte == 'l') {
            if params.split(';').any(|part| part == "1049") {
                self.switch_alt(final_byte == 'h');
            }
            return;
        }
        let numbers: Vec<usize> = params
            .split(';')
            .map(|part| part.parse::<usize>().unwrap_or(1))
            .collect();
        let at = |index: usize| numbers.get(index).copied().unwrap_or(1).max(1);
        let last_row = self.rows.saturating_sub(1);
        let last_col = self.cols.saturating_sub(1);
        match final_byte {
            'H' | 'f' => {
                self.cursor.0 = at(0).saturating_sub(1).min(last_row);
                self.cursor.1 = at(1).saturating_sub(1).min(last_col);
            }
            'G' => self.cursor.1 = at(0).saturating_sub(1).min(last_col),
            'd' => self.cursor.0 = at(0).saturating_sub(1).min(last_row),
            'A' => self.cursor.0 = self.cursor.0.saturating_sub(at(0)),
            'B' => self.cursor.0 = (self.cursor.0 + at(0)).min(last_row),
            'C' => self.cursor.1 = (self.cursor.1 + at(0)).min(last_col),
            'D' => self.cursor.1 = self.cursor.1.saturating_sub(at(0)),
            'J' | 'K' => {
                let mode = params
                    .split(';')
                    .next()
                    .and_then(|part| part.parse::<usize>().ok())
                    .unwrap_or(0);
                if final_byte == 'J' {
                    self.erase_display(mode);
                } else {
                    self.erase_line(mode);
                }
            }
            's' => self.saved = self.cursor,
            'u' => self.cursor = self.saved,
            _ => {}
        }
    }

    fn erase_display(&mut self, mode: usize) {
        let (row, col) = self.cursor;
        let grid = self.grid();
        match mode {
            0 => {
                for cells in grid.iter_mut().skip(row + 1) {
                    for cell in cells {
                        *cell = ' ';
                    }
                }
                if let Some(cells) = grid.get_mut(row) {
                    for cell in cells.iter_mut().skip(col) {
                        *cell = ' ';
                    }
                }
            }
            1 => {
                for cells in grid.iter_mut().take(row) {
                    for cell in cells {
                        *cell = ' ';
                    }
                }
                if let Some(cells) = grid.get_mut(row) {
                    for cell in cells.iter_mut().take(col + 1) {
                        *cell = ' ';
                    }
                }
            }
            _ => {
                for cells in grid.iter_mut() {
                    for cell in cells {
                        *cell = ' ';
                    }
                }
            }
        }
    }

    fn erase_line(&mut self, mode: usize) {
        let (_, col) = self.cursor;
        let row = self.cursor.0;
        let grid = self.grid();
        if let Some(cells) = grid.get_mut(row) {
            match mode {
                0 => {
                    for cell in cells.iter_mut().skip(col) {
                        *cell = ' ';
                    }
                }
                1 => {
                    for cell in cells.iter_mut().take(col + 1) {
                        *cell = ' ';
                    }
                }
                _ => {
                    for cell in cells.iter_mut() {
                        *cell = ' ';
                    }
                }
            }
        }
    }
}

/// Polls the screen until `ready` holds or the deadline passes.
pub fn wait_screen(
    pty: &Pty,
    screen: &mut Screen,
    deadline: Duration,
    ready: impl Fn(&str) -> bool,
) -> bool {
    let end = Instant::now() + deadline;
    loop {
        screen.poll(pty);
        if ready(&screen.text()) {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Whether the text carries a run of at least 64 hexadecimal characters, the
/// shape of a session handle that must never reach the board.
pub fn has_hex64(text: &str) -> bool {
    let mut run = 0;
    for c in text.chars() {
        if c.is_ascii_hexdigit() {
            run += 1;
            if run >= 64 {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

// ---------------------------------------------------------------------------
// Release measurement
// ---------------------------------------------------------------------------

/// Manager-tier scenarios assert their prerequisites instead of skipping.
pub fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

/// One raw frame with its wire length, so instruments can count bytes.
pub fn frame_line_of(client: &mut Client, deadline: Duration) -> (String, Value) {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    let value = serde_json::from_str(&line).expect("the frame parses");
    (line, value)
}

/// A client past the hello handshake, for scenarios that drive the raw wire.
pub fn raw_client(daemon: &Daemon) -> Client {
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let (line, reply) = frame_line_of(&mut client, AWAIT);
    assert_eq!(reply["ok"]["revision"], 1, "the hello reply: {line}");
    client
}

pub fn tested_exe() -> PathBuf {
    std::env::var_os("ACP_RELEASE_EXE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_acporter")))
}

/// The stripped musl release binary; missing means the build commands of the
/// acceptance step never ran. `ACP_RELEASE_EXE` names the published release
/// candidate instead of a locally built one.
pub fn release_exe() -> PathBuf {
    if let Some(path) = std::env::var_os("ACP_RELEASE_EXE") {
        return PathBuf::from(path);
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/x86_64-unknown-linux-musl/release-musl/acporter");
    path.canonicalize().unwrap_or_else(|error| {
        panic!(
            "the musl release binary is missing ({error}); build it first:\n  \
             rustup target add x86_64-unknown-linux-musl\n  \
             cargo build --locked --profile release-musl -j 2 \
             --target x86_64-unknown-linux-musl -p acporter --bin acporter"
        )
    })
}

/// Every flag, control character and speed of a `termios` value matches the
/// state before the session.
pub fn assert_termios_restored(original: &libc::termios, restored: &libc::termios) {
    assert_eq!(original.c_iflag, restored.c_iflag, "c_iflag is restored");
    assert_eq!(original.c_oflag, restored.c_oflag, "c_oflag is restored");
    assert_eq!(original.c_cflag, restored.c_cflag, "c_cflag is restored");
    assert_eq!(original.c_lflag, restored.c_lflag, "c_lflag is restored");
    assert_eq!(original.c_line, restored.c_line, "c_line is restored");
    assert_eq!(original.c_cc, restored.c_cc, "c_cc is restored");
    assert_eq!(original.c_ispeed, restored.c_ispeed, "c_ispeed is restored");
    assert_eq!(original.c_ospeed, restored.c_ospeed, "c_ospeed is restored");
}

/// Exit status, terminal settings, alternate screen and cursor are back to
/// how they were before the board started.
pub fn assert_restored(pty: &Pty, status: ExitStatus) {
    assert_eq!(status.code(), Some(0), "the board exits cleanly: {status}");
    let original = pty.original_termios();
    let restored = pty.termios();
    assert_termios_restored(&original, &restored);
    let out = pty.output();
    assert!(
        out.starts_with(b"\x1b[?1049h"),
        "the alternate screen is entered first: {:?}",
        String::from_utf8_lossy(&out[..out.len().min(64)])
    );
    assert!(
        out.ends_with(b"\x1b[?1049l\x1b[?25h"),
        "the alternate screen and cursor are restored last"
    );
    assert!(
        out.windows(6).any(|part| part == b"\x1b[?25l"),
        "the cursor is hidden during the session"
    );
    let last = out
        .windows(8)
        .rposition(|part| part == b"\x1b[?1049l")
        .expect("the alternate screen is left");
    if let Some(paste_on) = out.windows(8).rposition(|part| part == b"\x1b[?2004h") {
        let paste_off = out
            .windows(8)
            .rposition(|part| part == b"\x1b[?2004l")
            .expect("bracketed paste is disabled");
        assert!(
            paste_off > paste_on && paste_off < last,
            "bracketed paste is disabled before leaving the alternate screen"
        );
    }
    assert!(
        out[last + 8..] == *b"\x1b[?25h",
        "only the cursor-show follows the alternate screen exit: {:?}",
        String::from_utf8_lossy(&out[last + 8..])
    );
}
