use std::{
    io, panic,
    sync::{
        Once,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
};

use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    crossterm::{
        cursor::Show,
        event::{DisableBracketedPaste, EnableBracketedPaste},
        execute,
        terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
    },
};

const STEP_RAW: u8 = 1 << 0;
const STEP_ALT_SCREEN: u8 = 1 << 1;
const STEP_BRACKETED_PASTE: u8 = 1 << 2;
const STEP_CURSOR: u8 = 1 << 3;

static ACTIVE_STEPS: AtomicU8 = AtomicU8::new(0);
static HOOK_INSTALLED: Once = Once::new();
static EXIT_REQUESTED: AtomicBool = AtomicBool::new(false);
const EXIT_SIGNALS: [libc::c_int; 3] = [libc::SIGTERM, libc::SIGINT, libc::SIGHUP];

extern "C" fn request_exit(_: libc::c_int) {
    EXIT_REQUESTED.store(true, Ordering::SeqCst);
}

/// Owns the SIGTERM, SIGINT, and SIGHUP dispositions replaced for one board
/// session.
pub(super) struct ExitSignals {
    previous: [Option<(libc::c_int, libc::sigaction)>; 3],
}

impl ExitSignals {
    pub(super) fn install() -> io::Result<Self> {
        Self::install_for(EXIT_SIGNALS)
    }

    fn install_for(signals: [libc::c_int; 3]) -> io::Result<Self> {
        EXIT_REQUESTED.store(false, Ordering::SeqCst);
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = request_exit as *const () as usize;
        action.sa_flags = 0;
        action.sa_restorer = None;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
        }
        let mut guard = Self {
            previous: [None, None, None],
        };
        for (index, signal) in signals.into_iter().enumerate() {
            let mut previous: libc::sigaction = unsafe { std::mem::zeroed() };
            if unsafe { libc::sigaction(signal, &action, &mut previous) } != 0 {
                return Err(io::Error::last_os_error());
            }
            guard.previous[index] = Some((signal, previous));
        }
        Ok(guard)
    }

    pub(super) fn requested(&self) -> bool {
        EXIT_REQUESTED.load(Ordering::SeqCst)
    }
}

impl Drop for ExitSignals {
    fn drop(&mut self) {
        for (signal, previous) in self.previous.iter().flatten() {
            unsafe { libc::sigaction(*signal, previous, std::ptr::null_mut()) };
        }
        EXIT_REQUESTED.store(false, Ordering::SeqCst);
    }
}

struct EnterOps {
    raw: fn() -> io::Result<()>,
    alt_screen: fn(&mut io::Stdout) -> io::Result<()>,
    paste: fn(&mut io::Stdout) -> io::Result<()>,
    clear: fn(&mut Terminal<CrosstermBackend<io::Stdout>>) -> io::Result<()>,
}

const REAL_OPS: EnterOps = EnterOps {
    raw: enable_raw_mode,
    alt_screen: |stdout| execute!(stdout, EnterAlternateScreen),
    paste: |stdout| execute!(stdout, EnableBracketedPaste),
    clear: Terminal::clear,
};

fn install_panic_hook() {
    HOOK_INSTALLED.call_once(|| {
        let prev = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            restore_active();
            prev(info);
        }));
    });
}

fn restore_active() {
    let steps = ACTIVE_STEPS.swap(0, Ordering::AcqRel);
    if steps != 0 {
        restore_steps(steps);
    }
}

fn restore_steps(steps: u8) {
    if steps & STEP_RAW != 0 {
        let _ = disable_raw_mode();
    }
    if steps & STEP_BRACKETED_PASTE != 0 {
        let _ = execute!(io::stdout(), DisableBracketedPaste);
    }
    if steps & STEP_ALT_SCREEN != 0 {
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
    } else if steps & STEP_CURSOR != 0 {
        let _ = execute!(io::stdout(), Show);
    }
}

/// Owns the alternate screen, bracketed paste, and raw mode for the whole
/// board session.
pub(super) struct Screen {
    pub(super) terminal: Option<Terminal<CrosstermBackend<io::Stdout>>>,
}

impl Screen {
    pub(super) fn enter() -> io::Result<Self> {
        Self::enter_with(REAL_OPS)
    }

    fn enter_with(ops: EnterOps) -> io::Result<Self> {
        install_panic_hook();
        (ops.raw)()?;
        ACTIVE_STEPS.store(STEP_RAW, Ordering::Release);
        let mut guard = Self { terminal: None };
        let mut stdout = io::stdout();
        (ops.alt_screen)(&mut stdout)?;
        ACTIVE_STEPS.fetch_or(STEP_ALT_SCREEN | STEP_CURSOR, Ordering::AcqRel);
        (ops.paste)(&mut stdout)?;
        ACTIVE_STEPS.fetch_or(STEP_BRACKETED_PASTE, Ordering::AcqRel);
        let mut terminal = Terminal::new(CrosstermBackend::new(stdout))?;
        (ops.clear)(&mut terminal)?;
        guard.terminal = Some(terminal);
        Ok(guard)
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let steps = ACTIVE_STEPS.swap(0, Ordering::AcqRel);
        // Drop the ratatui terminal before restoring the screen so the
        // leave-screen and cursor-show sequence stays at the end of stdout.
        drop(self.terminal.take());
        if steps != 0 {
            restore_steps(steps);
        }
    }
}

pub(super) fn terminal_error(error: io::Error) -> (i32, String) {
    (1, format!("cannot use the terminal: {error}"))
}

#[cfg(test)]
mod tests {
    use std::{
        os::fd::{AsRawFd, FromRawFd},
        os::unix::{
            fs::{DirBuilderExt, PermissionsExt},
            process::CommandExt,
        },
        process::{Command, ExitStatus, Stdio},
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use ratatui::widgets::Paragraph;

    use super::*;

    fn assert_termios_eq(expected: &libc::termios, actual: &libc::termios) {
        assert_eq!(expected.c_iflag, actual.c_iflag, "c_iflag");
        assert_eq!(expected.c_oflag, actual.c_oflag, "c_oflag");
        assert_eq!(expected.c_cflag, actual.c_cflag, "c_cflag");
        assert_eq!(expected.c_lflag, actual.c_lflag, "c_lflag");
        assert_eq!(expected.c_line, actual.c_line, "c_line");
        assert_eq!(expected.c_cc, actual.c_cc, "c_cc");
        assert_eq!(expected.c_ispeed, actual.c_ispeed, "c_ispeed");
        assert_eq!(expected.c_ospeed, actual.c_ospeed, "c_ospeed");
    }

    static TEMP_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

    struct TempDir {
        path: std::path::PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let mut path = std::env::temp_dir();
            path.push(format!(
                "acporter-board-{label}-{}-{}",
                std::process::id(),
                TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .expect("private runtime directory creates");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .expect("private runtime directory permissions");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn current_disposition(signal: libc::c_int) -> libc::sigaction {
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::sigaction(signal, std::ptr::null(), &mut action) },
            0
        );
        action
    }

    fn assert_disposition_eq(expected: &libc::sigaction, actual: &libc::sigaction) {
        const MEANINGFUL_FLAGS: libc::c_int = libc::SA_NOCLDSTOP
            | libc::SA_NOCLDWAIT
            | libc::SA_SIGINFO
            | libc::SA_ONSTACK
            | libc::SA_RESTART
            | libc::SA_NODEFER
            | libc::SA_RESETHAND;
        assert_eq!(
            expected.sa_sigaction, actual.sa_sigaction,
            "signal handler restored"
        );
        assert_eq!(
            expected.sa_flags & MEANINGFUL_FLAGS,
            actual.sa_flags & MEANINGFUL_FLAGS,
            "signal flags restored"
        );
        for signal in 1..=64 {
            assert_eq!(
                unsafe { libc::sigismember(&expected.sa_mask, signal) },
                unsafe { libc::sigismember(&actual.sa_mask, signal) },
                "signal mask restored for {signal}"
            );
        }
    }

    fn bounded_output(bytes: &[u8]) -> String {
        const LIMIT: usize = 4096;
        let start = bytes.len().saturating_sub(LIMIT);
        String::from_utf8_lossy(&bytes[start..])
            .escape_default()
            .to_string()
    }

    fn board_ready(bytes: &[u8]) -> bool {
        const HEADER: &[u8] = b"\x1b[1;1Hacporter\x1b[1;10Hboard";
        bytes.windows(8).any(|part| part == b"\x1b[?1049h")
            && bytes.windows(8).any(|part| part == b"\x1b[?2004h")
            && bytes.windows(HEADER.len()).any(|part| part == HEADER)
    }

    fn run_child_in_pty(case: &str) -> (ExitStatus, Vec<u8>, libc::termios, libc::termios) {
        run_child_in_pty_with(case, None, None)
    }

    fn run_child_in_pty_with(
        case: &str,
        runtime_dir: Option<&std::path::Path>,
        signal: Option<libc::c_int>,
    ) -> (ExitStatus, Vec<u8>, libc::termios, libc::termios) {
        let mut master_fd: libc::c_int = -1;
        let mut slave_fd: libc::c_int = -1;
        let size = libc::winsize {
            ws_row: 24,
            ws_col: 80,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let rc = unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &size,
            )
        };
        assert_eq!(rc, 0, "openpty failed");
        unsafe {
            libc::fcntl(master_fd, libc::F_SETFD, libc::FD_CLOEXEC);
            libc::fcntl(slave_fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
        let mut original: libc::termios = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::tcgetattr(slave_fd, &mut original) }, 0);

        let exe = std::env::current_exe().expect("test binary path");
        let slave_in = unsafe { libc::dup(slave_fd) };
        let slave_out = unsafe { libc::dup(slave_fd) };
        let slave_err = unsafe { libc::dup(slave_fd) };
        assert!(slave_in >= 0 && slave_out >= 0 && slave_err >= 0);

        let mut command = Command::new(exe);
        command
            .args([
                "--exact",
                "board::terminal::tests::pty_terminal_recovery_child",
                "--nocapture",
            ])
            .env("ACP_TEST_TERMINAL_CASE", case)
            .stdin(unsafe { Stdio::from_raw_fd(slave_in) })
            .stdout(unsafe { Stdio::from_raw_fd(slave_out) })
            .stderr(unsafe { Stdio::from_raw_fd(slave_err) });
        command
            .env_remove("DISPLAY")
            .env_remove("WAYLAND_DISPLAY")
            .env_remove("WAYLAND_SOCKET");
        if let Some(dir) = runtime_dir {
            command.env("XDG_RUNTIME_DIR", dir);
        }
        unsafe {
            command.pre_exec(move || {
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().expect("child spawns");
        let master = unsafe { std::fs::File::from_raw_fd(master_fd) };
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&output);
        let reader_live = Arc::new(AtomicBool::new(true));
        let awake = Arc::clone(&reader_live);
        let read_fd = unsafe { libc::dup(master.as_raw_fd()) };
        assert!(read_fd >= 0);
        let reply_fd = unsafe { libc::dup(master.as_raw_fd()) };
        assert!(reply_fd >= 0);
        unsafe {
            libc::fcntl(read_fd, libc::F_SETFD, libc::FD_CLOEXEC);
            libc::fcntl(reply_fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
        let reader = thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while awake.load(Ordering::Relaxed) {
                let mut waited = [libc::pollfd {
                    fd: read_fd,
                    events: libc::POLLIN,
                    revents: 0,
                }];
                let ready = unsafe { libc::poll(waited.as_mut_ptr(), 1, 50) };
                if ready < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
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
                let n = unsafe { libc::read(read_fd, buf.as_mut_ptr().cast(), buf.len()) };
                if n <= 0 {
                    break;
                }
                let n = n as usize;
                if buf[..n].windows(4).any(|part| part == b"\x1b[6n") {
                    let reply = b"\x1b[1;1R";
                    let _ = unsafe { libc::write(reply_fd, reply.as_ptr().cast(), reply.len()) };
                }
                sink.lock().unwrap().extend_from_slice(&buf[..n]);
            }
            unsafe {
                libc::close(read_fd);
                libc::close(reply_fd);
            }
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut signaled = signal.is_none();
        let mut send_error: Option<(libc::c_int, io::Error)> = None;
        let status = loop {
            if let Some(signal) = signal
                && !signaled
            {
                let ready = {
                    let bytes = output.lock().unwrap();
                    board_ready(bytes.as_slice())
                };
                if ready {
                    let rc = unsafe { libc::kill(child.id() as libc::pid_t, signal) };
                    signaled = true;
                    if rc != 0 {
                        send_error = Some((signal, io::Error::last_os_error()));
                    }
                }
            }
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if Instant::now() >= deadline {
                let snapshot = output.lock().unwrap().clone();
                let _ = child.kill();
                let _ = child.wait();
                reader_live.store(false, Ordering::Relaxed);
                unsafe { libc::close(slave_fd) };
                drop(master);
                let _ = reader.join();
                panic!(
                    "child timed out for case {case}; output: {}",
                    bounded_output(&snapshot)
                );
            }
            thread::sleep(Duration::from_millis(10));
        };
        let mut restored: libc::termios = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::tcgetattr(slave_fd, &mut restored) }, 0);
        // Drain briefly so the reader consumes final bytes written before exit.
        thread::sleep(Duration::from_millis(50));
        reader_live.store(false, Ordering::Relaxed);
        unsafe { libc::close(slave_fd) };
        drop(master);
        let _ = reader.join();
        let bytes = output.lock().unwrap().clone();
        assert!(
            signaled,
            "child exited before the terminal was ready for case {case}: status {status}, output: {}",
            bounded_output(&bytes)
        );
        if let Some((signal, error)) = send_error {
            panic!(
                "cannot send signal {signal} to child: {error}; output: {}",
                bounded_output(&bytes)
            );
        }
        (status, bytes, original, restored)
    }

    #[test]
    fn pty_terminal_recovery_child() {
        let Ok(case) = std::env::var("ACP_TEST_TERMINAL_CASE") else {
            return;
        };
        match case.as_str() {
            "panic" => {
                let mut screen = Screen::enter().expect("screen enters");
                let terminal = screen.terminal.as_mut().expect("terminal exists");
                terminal
                    .draw(|frame| frame.render_widget(Paragraph::new("active"), frame.area()))
                    .expect("draw succeeds");
                panic!("injected board panic");
            }
            "fail_alt_screen" => {
                let result = Screen::enter_with(EnterOps {
                    alt_screen: |_| Err(io::Error::other("injected alt screen")),
                    ..REAL_OPS
                });
                assert!(result.is_err());
                std::process::exit(1);
            }
            "fail_paste" => {
                let result = Screen::enter_with(EnterOps {
                    paste: |_| Err(io::Error::other("injected paste")),
                    ..REAL_OPS
                });
                assert!(result.is_err());
                std::process::exit(1);
            }
            "fail_clear" => {
                let result = Screen::enter_with(EnterOps {
                    clear: |_| Err(io::Error::other("injected clear")),
                    ..REAL_OPS
                });
                assert!(result.is_err());
                std::process::exit(1);
            }
            "board_signal" => {
                let before = EXIT_SIGNALS.map(current_disposition);
                if let Err((code, message)) = crate::board::run(&["--all"]) {
                    eprintln!("{message}");
                    std::process::exit(code);
                }
                let after = EXIT_SIGNALS.map(current_disposition);
                for index in 0..EXIT_SIGNALS.len() {
                    assert_disposition_eq(&before[index], &after[index]);
                }
            }
            "partial_signal_install" => {
                let before = current_disposition(libc::SIGTERM);
                let result = ExitSignals::install_for([libc::SIGTERM, libc::SIGKILL, libc::SIGHUP]);
                assert!(result.is_err(), "an uncatchable signal fails installation");
                let after = current_disposition(libc::SIGTERM);
                assert_disposition_eq(&before, &after);
            }
            other => panic!("unknown terminal test case: {other}"),
        }
    }

    #[test]
    fn restore_steps_is_idempotent() {
        restore_steps(0);
        restore_active();
        restore_active();
    }

    #[test]
    fn panic_restores_terminal_before_printing_message() {
        let (status, out, original, restored) = run_child_in_pty("panic");
        assert!(!status.success(), "panic exits nonzero: {status}");
        assert_termios_eq(&original, &restored);
        let paste_off = out
            .windows(8)
            .rposition(|part| part == b"\x1b[?2004l")
            .expect("paste disabled");
        let leave_alt = out
            .windows(8)
            .rposition(|part| part == b"\x1b[?1049l")
            .expect("alt screen left");
        let show = out
            .windows(6)
            .position(|part| part == b"\x1b[?25h")
            .expect("cursor shown");
        let text = String::from_utf8_lossy(&out);
        let panic_at = text
            .find("injected board panic")
            .expect("panic message visible");
        assert!(paste_off < leave_alt, "paste disables before alt exit");
        assert!(show > leave_alt, "cursor shows after alt exit");
        assert!(
            panic_at > leave_alt,
            "panic message appears on normal screen: {text:?}"
        );
    }

    #[test]
    fn partial_startup_failures_restore_each_completed_step() {
        let (status, out, original, restored) = run_child_in_pty("fail_alt_screen");
        assert_eq!(status.code(), Some(1));
        assert_termios_eq(&original, &restored);
        assert!(
            !out.windows(8).any(|part| part == b"\x1b[?1049h"),
            "alt screen never entered"
        );
        assert!(
            !out.windows(8).any(|part| part == b"\x1b[?2004h"),
            "paste never enabled"
        );

        let (status, out, original, restored) = run_child_in_pty("fail_paste");
        assert_eq!(status.code(), Some(1));
        assert_termios_eq(&original, &restored);
        assert!(
            out.windows(8).any(|part| part == b"\x1b[?1049h"),
            "alt screen entered"
        );
        assert!(
            out.windows(8).any(|part| part == b"\x1b[?1049l"),
            "alt screen left"
        );
        assert!(
            out.windows(6).any(|part| part == b"\x1b[?25h"),
            "cursor shown"
        );
        assert!(
            !out.windows(8).any(|part| part == b"\x1b[?2004h"),
            "paste never enabled"
        );

        let (status, out, original, restored) = run_child_in_pty("fail_clear");
        assert_eq!(status.code(), Some(1));
        assert_termios_eq(&original, &restored);
        let paste_off = out
            .windows(8)
            .rposition(|part| part == b"\x1b[?2004l")
            .expect("paste disabled");
        let leave_alt = out
            .windows(8)
            .rposition(|part| part == b"\x1b[?1049l")
            .expect("alt screen left");
        assert!(paste_off < leave_alt);
        assert!(out.windows(6).any(|part| part == b"\x1b[?25h"));
    }

    #[test]
    fn partial_signal_installation_restores_prior_dispositions() {
        let (status, out, _, _) = run_child_in_pty("partial_signal_install");
        assert!(
            status.success(),
            "child verifies and exits normally: {status}; output: {}",
            bounded_output(&out)
        );
    }

    #[test]
    fn signal_exits_restore_the_terminal() {
        let runtime = TempDir::new("signals");
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            let (status, out, original, restored) =
                run_child_in_pty_with("board_signal", Some(&runtime.path), Some(signal));
            assert!(
                status.success(),
                "signal {signal} exits normally: {status}; output: {}",
                bounded_output(&out)
            );
            assert_termios_eq(&original, &restored);
            let enter_alt = out
                .windows(8)
                .position(|part| part == b"\x1b[?1049h")
                .expect("alt screen entered");
            let paste_on = out
                .windows(8)
                .position(|part| part == b"\x1b[?2004h")
                .expect("paste enabled");
            let paste_off = out
                .windows(8)
                .rposition(|part| part == b"\x1b[?2004l")
                .expect("paste disabled");
            let leave_alt = out
                .windows(8)
                .rposition(|part| part == b"\x1b[?1049l")
                .expect("alt screen left");
            let show = out
                .windows(6)
                .rposition(|part| part == b"\x1b[?25h")
                .expect("cursor shown");
            assert!(leave_alt > enter_alt, "alt screen left after enter");
            assert!(paste_off > paste_on, "paste disabled after enable");
            assert!(leave_alt > paste_on, "teardown after the active screen");
            assert!(paste_off < leave_alt, "paste disables before alt exit");
            assert!(show > leave_alt, "cursor shows after alt exit");
        }
    }
}
