use std::{
    io, panic,
    sync::{
        Once,
        atomic::{AtomicU8, Ordering},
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
        os::unix::process::CommandExt,
        process::{Command, ExitStatus, Stdio},
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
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

    fn run_child_in_pty(case: &str) -> (ExitStatus, Vec<u8>, libc::termios, libc::termios) {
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
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                reader_live.store(false, Ordering::Relaxed);
                unsafe { libc::close(slave_fd) };
                drop(master);
                let _ = reader.join();
                panic!("child timed out for case {case}");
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
}
