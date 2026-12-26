use std::io;

use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    crossterm::{
        cursor::Show,
        execute,
        terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
    },
};

/// Owns the alternate screen and raw mode for the whole board session.
pub(super) struct Screen {
    pub(super) terminal: Option<Terminal<CrosstermBackend<io::Stdout>>>,
}

impl Screen {
    pub(super) fn enter() -> io::Result<Self> {
        let mut stdout = io::stdout();
        enable_raw_mode()?;
        execute!(stdout, EnterAlternateScreen)?;
        let mut terminal = Terminal::new(CrosstermBackend::new(stdout))?;
        terminal.clear()?;
        Ok(Self {
            terminal: Some(terminal),
        })
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        drop(self.terminal.take());
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
    }
}

pub(super) fn terminal_error(error: io::Error) -> (i32, String) {
    (1, format!("cannot use the terminal: {error}"))
}
