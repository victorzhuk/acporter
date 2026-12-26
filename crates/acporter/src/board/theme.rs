use ratatui::style::{Color, Style};

pub(in crate::board) fn connection_alert() -> Style {
    Style::default().fg(Color::Red)
}

pub(in crate::board) fn selected_row(focused: bool) -> Style {
    if focused {
        Style::default().reversed()
    } else {
        Style::default()
    }
}

pub(in crate::board) fn group_header() -> Style {
    Style::default().bold()
}

pub(in crate::board) fn worker_state(waiting: bool, state: &str) -> Style {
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

pub(in crate::board) fn outcome(outcome: Option<&str>) -> Style {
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

pub(in crate::board) fn finding_severity(severity: &str, selected_focused: bool) -> Style {
    let style = match severity {
        "warning" => Style::default().fg(Color::Yellow),
        "critical" => Style::default().fg(Color::Red),
        _ => Style::default(),
    };
    if selected_focused {
        style.reversed()
    } else {
        style
    }
}
