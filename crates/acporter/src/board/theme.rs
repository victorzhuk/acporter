use std::ffi::OsStr;

use ratatui::style::{Color, Style};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::board) struct Theme {
    color: bool,
}

impl Theme {
    pub(in crate::board) fn from_env() -> Self {
        Self::from_var(std::env::var_os("NO_COLOR").as_deref())
    }

    pub(in crate::board) fn from_var(no_color: Option<&OsStr>) -> Self {
        Self {
            color: no_color.is_none_or(|value| value.is_empty()),
        }
    }

    pub(in crate::board) fn with_color(color: bool) -> Self {
        Self { color }
    }

    pub(in crate::board) fn connection_alert(self) -> Style {
        if self.color {
            Style::default().fg(Color::Red)
        } else {
            Style::default().bold()
        }
    }

    pub(in crate::board) fn selected_row(self, focused: bool) -> Style {
        if focused {
            Style::default().reversed()
        } else {
            Style::default()
        }
    }

    pub(in crate::board) fn group_header(self) -> Style {
        Style::default().bold()
    }

    pub(in crate::board) fn worker_state(self, waiting: bool, state: &str) -> Style {
        if !self.color {
            return if waiting {
                Style::default().bold()
            } else {
                Style::default()
            };
        }
        if waiting {
            Style::default().fg(Color::Yellow)
        } else {
            match state {
                "busy" => Style::default().fg(Color::Green),
                "starting" => Style::default().fg(Color::Cyan),
                "idle" => Style::default().fg(Color::DarkGray),
                _ => Style::default(),
            }
        }
    }

    pub(in crate::board) fn outcome(self, outcome: Option<&str>) -> Style {
        if !self.color {
            return Style::default();
        }
        match outcome {
            Some("cancelled") => Style::default().fg(Color::Yellow),
            Some(text)
                if text.contains("error")
                    || text.contains("failed")
                    || text == "timeout"
                    || text == "protocol" =>
            {
                Style::default().fg(Color::Red)
            }
            _ => Style::default(),
        }
    }

    pub(in crate::board) fn finding_severity(
        self,
        severity: &str,
        selected_focused: bool,
    ) -> Style {
        let style = if self.color {
            match severity {
                "warning" => Style::default().fg(Color::Yellow),
                "critical" => Style::default().fg(Color::Red),
                _ => Style::default(),
            }
        } else if severity == "critical" {
            Style::default().bold()
        } else {
            Style::default()
        };
        if selected_focused {
            style.reversed()
        } else {
            style
        }
    }

    pub(in crate::board) fn pane_border(self, focused: bool) -> Style {
        if !focused {
            Style::default()
        } else if self.color {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default().bold()
        }
    }

    pub(in crate::board) fn pane_title(self, focused: bool) -> Style {
        if !focused {
            Style::default()
        } else if self.color {
            Style::default().fg(Color::Cyan).bold()
        } else {
            Style::default().bold()
        }
    }

    pub(in crate::board) fn stale(self) -> Style {
        if self.color {
            Style::default().fg(Color::Yellow)
        } else {
            Style::default().bold()
        }
    }

    pub(in crate::board) fn scrollbar_thumb(self) -> Style {
        if self.color {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default().bold()
        }
    }

    pub(in crate::board) fn scrollbar_track(self) -> Style {
        if self.color {
            Style::default().fg(Color::DarkGray)
        } else {
            Style::default()
        }
    }

    pub(in crate::board) fn peer_status(self, status: &str) -> Style {
        if !self.color {
            return match status {
                "waiting" | "error" | "failed" => Style::default().bold(),
                _ => Style::default(),
            };
        }
        match status {
            "working" | "busy" | "running" => Style::default().fg(Color::Green),
            "waiting" => Style::default().fg(Color::Yellow),
            "idle" => Style::default().fg(Color::DarkGray),
            "error" | "failed" => Style::default().fg(Color::Red),
            _ => Style::default(),
        }
    }

    pub(in crate::board) fn peer_outcome_style(self, kind: &str) -> Style {
        if !self.color {
            return match kind {
                "rejected" | "unconfirmed" | "error" => Style::default().bold(),
                _ => Style::default(),
            };
        }
        match kind {
            "replied" => Style::default().fg(Color::Green),
            "no_reply" => Style::default().fg(Color::Cyan),
            "rejected" | "error" => Style::default().fg(Color::Red),
            "unconfirmed" => Style::default().fg(Color::Yellow),
            _ => Style::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_color_disables_color_only_when_set_and_non_empty() {
        assert!(Theme::from_var(None).color);
        assert!(Theme::from_var(Some(OsStr::new(""))).color);
        assert!(!Theme::from_var(Some(OsStr::new("1"))).color);
        assert!(!Theme::from_var(Some(OsStr::new("0"))).color);
    }

    #[test]
    fn disabled_theme_never_sets_fg_or_bg() {
        let theme = Theme::with_color(false);
        for style in [
            theme.connection_alert(),
            theme.selected_row(true),
            theme.selected_row(false),
            theme.group_header(),
            theme.worker_state(true, "busy"),
            theme.worker_state(false, "busy"),
            theme.worker_state(false, "starting"),
            theme.worker_state(false, "idle"),
            theme.outcome(Some("cancelled")),
            theme.outcome(Some("failed")),
            theme.finding_severity("warning", false),
            theme.finding_severity("critical", true),
            theme.pane_border(true),
            theme.pane_title(true),
            theme.stale(),
            theme.scrollbar_thumb(),
            theme.scrollbar_track(),
            theme.peer_status("waiting"),
            theme.peer_status("working"),
            theme.peer_status("idle"),
            theme.peer_status("error"),
            theme.peer_outcome_style("replied"),
            theme.peer_outcome_style("no_reply"),
            theme.peer_outcome_style("rejected"),
            theme.peer_outcome_style("unconfirmed"),
            theme.peer_outcome_style("error"),
        ] {
            assert_eq!(style.fg, None);
            assert_eq!(style.bg, None);
        }
    }
}
