//! Release evidence for the board: workload traffic totals with the board
//! attached, the stripped musl executable, and warm-status p95 with the board
//! polling. Every test needs a user manager and runs `#[ignore]`d, serially,
//! behind the disposable manager wrapper.

mod support;

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use support::{
    Client, Daemon, Pty, Reply, Screen, claim, close, hello, private_dir, send, snapshot, spawn,
    wait_screen,
};

const CALL: Duration = Duration::from_secs(20);

/// Manager-tier scenarios assert their prerequisites instead of skipping.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

/// One raw frame with its wire length, so instruments can count bytes.
fn frame_line_of(client: &mut Client, deadline: Duration) -> (String, Value) {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    let value = serde_json::from_str(&line).expect("the frame parses");
    (line, value)
}

/// A client past the hello handshake, for scenarios that drive the raw wire.
fn raw_client(daemon: &Daemon) -> Client {
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let (line, reply) = frame_line_of(&mut client, CALL);
    assert_eq!(reply["ok"]["revision"], 1, "the hello reply: {line}");
    client
}

fn raw_spawn(client: &mut Client, ws: &Path, prompt: &str, id: u64) -> String {
    let frame = json!({
        "id": id, "op": "spawn", "cwd": ws.to_string_lossy(),
        "source": "peer", "prompt": prompt,
    });
    let line = format!("{frame}\n");
    client.send_raw(line.as_bytes());
    line
}

fn snapshot_of(client: &mut Client, cwd: Option<&Path>) -> Value {
    ok_of(client.call(snapshot(cwd), CALL))
}

/// Sums a peer wire log into per-direction bytes and frames.
fn wire_sums(path: &Path) -> (u64, u64, u64, u64) {
    let text = fs::read_to_string(path).expect("the peer wire log exists");
    let mut sums = [0u64; 4];
    for line in text.lines() {
        let parts: Vec<&str> = line.split(' ').collect();
        assert_eq!(parts.len(), 3, "wire line {line:?}");
        let (bytes, frames) = (
            parts[1].parse::<u64>().expect("wire bytes"),
            parts[2].parse::<u64>().expect("wire frames"),
        );
        let slot = match parts[0] {
            "in" => 0,
            "out" => 2,
            other => panic!("wire direction {other:?}"),
        };
        sums[slot] += bytes;
        sums[slot + 1] += frames;
    }
    (sums[0], sums[1], sums[2], sums[3])
}

struct RunInstruments {
    ipc_in_bytes: u64,
    ipc_in_frames: u64,
    ipc_out_bytes: u64,
    ipc_out_frames: u64,
}

const WORKLOAD_IDS: [u64; 4] = [1, 2, 3, 99];

fn counts_as_out(meter: &mut RunInstruments, frame: &Value, length: usize) {
    if WORKLOAD_IDS.contains(&frame["id"].as_u64().unwrap_or(u64::MAX)) {
        meter.ipc_out_bytes += length as u64 + 1;
        meter.ipc_out_frames += 1;
    }
}

fn workload_toml(port: u16) -> String {
    format!(
        "[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:{port}/v1/metrics\"\ninterval_secs = 1\n"
    )
}

/// A scripted OTLP collector: every request head and body is recorded.
struct FakeCollector {
    _listener: Arc<TcpListener>,
    port: u16,
    // The recorded request heads and bodies stay available for debugging a
    // failed run; the totals scenarios only need the endpoint to answer.
    #[expect(dead_code)]
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    #[expect(dead_code)]
    heads: Arc<Mutex<Vec<String>>>,
}

fn fake_collector(statuses: &[u16]) -> FakeCollector {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake collector binds");
    let port = listener
        .local_addr()
        .expect("the fake collector port")
        .port();
    let listener = Arc::new(listener);
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let heads = Arc::new(Mutex::new(Vec::new()));
    {
        let listener = Arc::clone(&listener);
        let bodies = Arc::clone(&bodies);
        let heads = Arc::clone(&heads);
        let statuses: Vec<u16> = statuses.to_vec();
        thread::spawn(move || {
            let mut served = 0usize;
            loop {
                if Arc::strong_count(&listener) == 1 {
                    break;
                }
                let Ok((mut stream, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                };
                let head = read_http_head(&mut stream);
                let body = read_http_body(&mut stream, &head);
                heads.lock().expect("the heads lock").push(head);
                bodies.lock().expect("the bodies lock").push(body);
                let status = statuses[served % statuses.len()];
                served += 1;
                let answer = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(answer.as_bytes());
            }
        });
    }
    FakeCollector {
        _listener: listener,
        port,
        bodies,
        heads,
    }
}

fn read_http_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).is_err() {
            break;
        }
        head.push(byte[0]);
        if head.len() > 16384 {
            break;
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

fn read_http_body(stream: &mut TcpStream, head: &str) -> Vec<u8> {
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    if stream.read_exact(&mut body).is_err() {
        body.clear();
    }
    body
}

/// The stripped musl release binary; missing means the build commands of the
/// acceptance step never ran.
fn release_exe() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/x86_64-unknown-linux-musl/release/acporter");
    path.canonicalize().unwrap_or_else(|error| {
        panic!(
            "the musl release binary is missing ({error}); build it first:\n  \
             rustup target add x86_64-unknown-linux-musl\n  \
             cargo rustc --locked --release -j 2 --target x86_64-unknown-linux-musl \
             -p acporter --bin acporter -- -C strip=symbols"
        )
    })
}

/// Every flag, control character and speed of a `termios` value matches the
/// state before the session.
fn assert_termios_restored(original: &libc::termios, restored: &libc::termios) {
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
fn assert_restored(pty: &Pty, status: ExitStatus) {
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
    assert!(
        out[last + 8..] == *b"\x1b[?25h",
        "only the cursor-show follows the alternate screen exit: {:?}",
        String::from_utf8_lossy(&out[last + 8..])
    );
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

#[ignore]
#[test]
fn board_polling_leaves_workload_totals_unchanged() {
    require_prerequisites();
    run_board_traffic("A", false);
    run_board_traffic("B", true);
}

fn run_board_traffic(label: &str, all: bool) {
    let ws = private_dir();
    let runtime = private_dir();
    let wire = std::env::temp_dir().join(format!(
        "acporter-board-release-wire-{label}-{}.log",
        std::process::id()
    ));
    let _ = fs::remove_file(&wire);
    let collector = if all {
        Some(fake_collector(&[200]))
    } else {
        None
    };
    // The endpoint must name the live collector port, so build the toml
    // after the collector exists.
    let extra = collector
        .as_ref()
        .map(|collector| workload_toml(collector.port))
        .unwrap_or_default();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_WIRE"],
        &[("ACP_PEER_WIRE", wire.to_string_lossy().as_ref())],
        &[],
        &[],
        Some(runtime.path()),
        &extra,
    );
    daemon.await_ready();
    let mut meter = RunInstruments {
        ipc_in_bytes: 0,
        ipc_in_frames: 0,
        ipc_out_bytes: 0,
        ipc_out_frames: 0,
    };

    let mut command = if all {
        daemon.command(&["board", "--all"])
    } else {
        daemon.command(&["board"])
    };
    command.current_dir(ws.path());
    let mut pty = Pty::spawn(&mut command, 120, 40);
    let mut screen = Screen::new(120, 40);
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(15), |text| {
            text.contains("  connected  sample")
        }),
        "the board never connected: {}",
        screen.text()
    );
    thread::sleep(Duration::from_secs(11));

    let mut work = raw_client(&daemon);
    let spawn_line = raw_spawn(&mut work, ws.path(), "notify", 1);
    meter.ipc_in_bytes += spawn_line.len() as u64;
    meter.ipc_in_frames += 1;
    let end = Instant::now() + Duration::from_secs(30);
    let handle = loop {
        let now = Instant::now();
        assert!(now < end, "the spawn reply never arrived");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame.get("observation").is_some() || frame["id"].as_u64() != Some(1) {
            continue;
        }
        if frame.get("update").is_some() {
            continue;
        }
        assert!(frame.get("ok").is_some(), "the spawn failed: {frame}");
        break frame["ok"]["handle"]
            .as_str()
            .expect("the handle")
            .to_owned();
    };

    let mut claim_frame = claim(ws.path(), &handle);
    claim_frame["id"] = json!(99);
    let claim_line = format!("{claim_frame}\n");
    work.send_raw(claim_line.as_bytes());
    meter.ipc_in_bytes += claim_line.len() as u64;
    meter.ipc_in_frames += 1;
    let (line, frame) = frame_line_of(&mut work, CALL);
    counts_as_out(&mut meter, &frame, line.len());
    assert!(frame.get("ok").is_some(), "the claim failed: {frame}");

    let send_line = {
        let mut frame = send(ws.path(), &handle, "split");
        frame["id"] = json!(2);
        let line = format!("{frame}\n");
        work.send_raw(line.as_bytes());
        line
    };
    meter.ipc_in_bytes += send_line.len() as u64;
    meter.ipc_in_frames += 1;
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let now = Instant::now();
        assert!(now < end, "the split turn never finished");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame["id"].as_u64() == Some(2) && frame.get("update").is_none() {
            assert!(frame.get("ok").is_some(), "the split turn failed: {frame}");
            break;
        }
    }

    let close_line = {
        let mut frame = close(ws.path(), &handle);
        frame["id"] = json!(3);
        let line = format!("{frame}\n");
        work.send_raw(line.as_bytes());
        line
    };
    meter.ipc_in_bytes += close_line.len() as u64;
    meter.ipc_in_frames += 1;
    let end = Instant::now() + CALL;
    loop {
        let now = Instant::now();
        assert!(now < end, "the close reply never arrived");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame["id"].as_u64() == Some(3) && frame.get("update").is_none() {
            break;
        }
    }
    drop(work);

    pty.send(b"q");
    let status = pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(&pty, status);

    let mut reader = daemon.client();
    let snap = snapshot_of(&mut reader, Some(ws.path()));
    let sums = wire_sums(&wire);
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["bytes"].as_u64(),
        Some(meter.ipc_in_bytes),
        "run {label}: ipc in bytes: snapshot {} vs client {}",
        snap["traffic"]["ipc"]["in"]["bytes"],
        meter.ipc_in_bytes,
    );
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["frames"].as_u64(),
        Some(meter.ipc_in_frames),
        "run {label}: ipc in frames"
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["bytes"].as_u64(),
        Some(meter.ipc_out_bytes),
        "run {label}: ipc out bytes"
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["frames"].as_u64(),
        Some(meter.ipc_out_frames),
        "run {label}: ipc out frames"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums.2),
        "run {label}: acp in bytes vs wire out"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["frames"].as_u64(),
        Some(sums.3),
        "run {label}: acp in frames vs wire out"
    );
    assert_eq!(
        snap["traffic"]["acp"]["out"]["bytes"].as_u64(),
        Some(sums.0),
        "run {label}: acp out bytes vs wire in"
    );
    assert_eq!(
        snap["traffic"]["acp"]["out"]["frames"].as_u64(),
        Some(sums.1),
        "run {label}: acp out frames vs wire in"
    );
    // The workload sends two prompts: `notify` and `split` both end with
    // `end_turn` in the peer fixture, so the daemon completes two turns.
    assert_eq!(
        snap["turns"]["completed"].as_u64(),
        Some(2),
        "run {label}: two completed turns"
    );
    println!(
        "BOARD_RECORD | traffic | {label} | ipc {} {} {} {} | acp {} {} {} {}",
        meter.ipc_in_bytes,
        meter.ipc_in_frames,
        meter.ipc_out_bytes,
        meter.ipc_out_frames,
        snap["traffic"]["acp"]["in"]["bytes"],
        snap["traffic"]["acp"]["in"]["frames"],
        snap["traffic"]["acp"]["out"]["bytes"],
        snap["traffic"]["acp"]["out"]["frames"],
    );
    let _ = fs::remove_file(&wire);
}

#[ignore]
#[test]
fn board_release_size_and_warm_status_p95() {
    require_prerequisites();
    let exe = release_exe();
    let fixture_peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    let release_peer = exe.with_file_name("acp_peer");
    if !release_peer.is_file() {
        fs::copy(&fixture_peer, &release_peer)
            .expect("the peer fixture is copied beside the release binary");
    }
    let bytes = fs::metadata(&exe).expect("the release binary exists").len();

    let ws = private_dir();
    let idle = private_dir();
    // The daemon refuses to start without XDG_RUNTIME_DIR, so the launch
    // names a private runtime instead of the shared fallback.
    let runtime = private_dir();
    let mut daemon = Daemon::launch_exe(&exe, &[], &[], &[], &[], Some(runtime.path()), "");
    daemon.await_ready();
    let mut client = daemon.client();
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));

    let mut command = daemon.command_exe(&exe, &["board"]);
    command.current_dir(ws.path());
    let mut pty = Pty::spawn(&mut command, 120, 40);
    let mut screen = Screen::new(120, 40);
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(15), |text| {
            text.contains("  connected  sample")
        }),
        "the board never connected: {}",
        screen.text()
    );
    thread::sleep(Duration::from_secs(11));

    let mut raw = raw_client(&daemon);
    let mut samples: Vec<Duration> = Vec::new();
    let mut payload = 0usize;
    for index in 1..=200 {
        let frame = json!({"id": index, "op": "status", "cwd": idle.path().to_string_lossy()});
        let line = format!("{frame}\n");
        let began = Instant::now();
        raw.send_raw(line.as_bytes());
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            let now = Instant::now();
            assert!(now < end, "status round trip {index} never answered");
            let (reply_line, reply) = frame_line_of(&mut raw, end - now);
            if reply["id"].as_u64() == Some(index) && reply.get("update").is_none() {
                payload = reply_line.len() + 1;
                break;
            }
        }
        samples.push(began.elapsed());
        thread::sleep(Duration::from_millis(5));
    }
    samples.sort();
    let p95 = samples[189];
    assert!(p95 > Duration::ZERO, "the p95 sample is zero");
    let worst = samples.last().copied().expect("the samples exist");
    assert!(
        worst < Duration::from_secs(5),
        "a status round trip took {worst:?}"
    );

    pty.send(b"q");
    let status = pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(&pty, status);

    println!(
        "BOARD_RECORD | release | bytes={bytes} limit=3000000 target=x86_64-unknown-linux-musl"
    );
    println!(
        "BOARD_RECORD | warm-status-p95 | p95Us={} samples=200 concurrency=1 spacingMs=5 payloadBytes={payload} targetUs=1000 daemon=release board=attached exporter=noop",
        p95.as_micros()
    );
    assert!(
        bytes <= 3_000_000,
        "the stripped release binary is {bytes} bytes, above the 3000000 gate"
    );
    assert!(
        p95 <= Duration::from_millis(1),
        "the warm status p95 is {p95:?}, above the 1 ms gate"
    );
}
