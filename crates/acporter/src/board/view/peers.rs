use std::collections::BTreeMap;

use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    text::Line,
    widgets::{
        Block, Cell, Paragraph, Row, Scrollbar, ScrollbarOrientation, ScrollbarState, Table,
        TableState, Wrap,
    },
};

use crate::board::{
    data::{PeerMessageResult, PeerOutcome, PeerRow},
    editor::TextEditor,
    keys::{footer_hints, pack_footer, truncate_ellipsis},
    model::{Model, PeerBinding, PeersLoadState},
    theme::Theme,
};

use super::{
    format::{age_dur, field, fit_peer_label, peer_activity_age},
    layout::{min_width, peer_status_lines, peers_layout, wrapped_line_count},
    main::render_editor_line,
};

fn detail_layout_metrics(
    model: &Model,
    area: Rect,
    lines: &[Line<'_>],
    overlay: bool,
) -> (Rect, bool, Rect, usize, usize, u16) {
    let inner = Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    let viewport = usize::from(inner.height);
    let total_plain = wrapped_line_count(lines, usize::from(inner.width));
    let overflow = viewport > 0 && total_plain > viewport;
    let show_bar = overflow
        && ((!overlay && area.width >= 34) || area.width > min_width(model.all))
        && inner.width > 1;
    let content_area = if show_bar {
        Rect {
            width: inner.width - 1,
            ..inner
        }
    } else {
        inner
    };
    let total = wrapped_line_count(lines, usize::from(content_area.width));
    let max_scroll = u16::try_from(total.saturating_sub(viewport)).unwrap_or(u16::MAX);
    (inner, show_bar, content_area, viewport, total, max_scroll)
}

pub(in crate::board) fn peer_detail_max_scroll(
    model: &Model,
    area: Rect,
    lines: &[Line<'_>],
    overlay: bool,
) -> u16 {
    detail_layout_metrics(model, area, lines, overlay).5
}

pub(super) fn render_peers(model: &Model, frame: &mut Frame, area: Rect) {
    let Some(layout) = peers_layout(model, area) else {
        return;
    };
    let header_line = peers_header_line(model);
    frame.render_widget(
        Paragraph::new(header_line),
        Rect::new(area.x, area.y, area.width, 1),
    );
    let status = peer_status_lines(model);
    for (idx, line) in status.into_iter().enumerate() {
        let style = if model.peers.disconnect_warning.is_some() {
            model.theme.stale()
        } else {
            model.theme.connection_alert()
        };
        frame.render_widget(
            Paragraph::new(line).style(style),
            Rect::new(area.x, area.y + 1 + idx as u16, area.width, 1),
        );
    }
    if layout.overlay {
        if let Some(detail_area) = layout.detail {
            render_peer_detail(model, frame, detail_area, true);
        }
    } else {
        if let Some(list_area) = layout.list {
            render_peer_list(model, frame, list_area);
        }
        if let Some(detail_area) = layout.detail {
            render_peer_detail(model, frame, detail_area, false);
        }
    }
    render_peer_footer(model, frame, layout.footer);
}

fn peers_header_line(model: &Model) -> Line<'static> {
    use ratatui::text::Span;
    let scope = if model.all {
        "all workspaces".to_owned()
    } else {
        model
            .live
            .scope_label
            .clone()
            .unwrap_or_else(|| "launch workspace".to_owned())
    };
    let state_span = if model.connection.connected {
        Span::from("  connected")
    } else if model.connection.next_connect.is_some() {
        Span::styled("  disconnected", model.theme.connection_alert())
    } else {
        Span::styled("  connecting", model.theme.connection_alert())
    };
    let mut spans = vec![
        Span::from("Attached peers"),
        Span::from(format!("  {scope}")),
        state_span,
    ];
    if let Some(stale) = model.connection.stale_for {
        spans.push(Span::styled(
            format!("  stale {}", age_dur(stale)),
            model.theme.stale(),
        ));
    } else if model.peers.stale {
        spans.push(Span::styled("  stale", model.theme.stale()));
    }
    Line::from(spans)
}

fn render_peer_list(model: &Model, frame: &mut Frame, area: Rect) {
    let inner = Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    let total = model.peers.rows.len();
    let viewport = usize::from(inner.height.saturating_sub(1));
    let overflow = viewport > 0 && total > viewport;
    let show_bar = overflow && area.width > min_width(model.all) && inner.width > 1;
    let table_area = if show_bar {
        Rect {
            width: inner.width - 1,
            ..inner
        }
    } else {
        inner
    };

    let mut title = "Attached peers".to_owned();
    if model.peers.stale {
        title.push_str(" (stale)");
    } else if model.peers.load_state == PeersLoadState::Loading && total == 0 {
        title.push_str(" (loading)");
    }
    if overflow {
        title.push_str(&format!("  {}/{}", model.peers.cursor + 1, total));
    }
    let block = Block::bordered()
        .title(title)
        .title_style(model.theme.pane_title(true))
        .border_style(model.theme.pane_border(true));
    frame.render_widget(block, area);

    if total == 0 {
        let message = match model.peers.load_state {
            PeersLoadState::Idle | PeersLoadState::Loading => {
                "loading attached peers...".to_owned()
            }
            PeersLoadState::Ready => "no attached peers in scope".to_owned(),
            PeersLoadState::Failed => match &model.peers.error {
                Some(error) => format!("peers unavailable: {error}"),
                None => "peers unavailable".to_owned(),
            },
        };
        let style = if model.peers.load_state == PeersLoadState::Failed {
            model.theme.connection_alert()
        } else {
            ratatui::style::Style::default()
        };
        frame.render_widget(
            Paragraph::new(message)
                .style(style)
                .wrap(Wrap { trim: false }),
            inner,
        );
        return;
    }

    let parts = model.peer_display_parts();
    let ws_labels = model.peer_workspace_labels();
    let inner_w = usize::from(table_area.width);
    let show_full = if model.all {
        inner_w >= 74
    } else {
        inner_w >= 62
    };
    let (headers, widths, peer_col_w): (Vec<Cell>, Vec<Constraint>, usize) = if show_full {
        let fixed = 10 + 2 + 14 + 2 + 2 + 8 + 2 + 4;
        let peer_w = inner_w.saturating_sub(fixed).max(16);
        (
            vec![
                Cell::from("STATUS"),
                Cell::from("WORKSPACE"),
                Cell::from("PEER"),
                Cell::from("ACTIVE"),
                Cell::from("SUB"),
            ],
            vec![
                Constraint::Length(10),
                Constraint::Length(14),
                Constraint::Min(16),
                Constraint::Length(8),
                Constraint::Length(4),
            ],
            peer_w,
        )
    } else if model.all {
        let fixed = 9 + 2 + 12 + 2;
        let peer_w = inner_w.saturating_sub(fixed).max(12);
        (
            vec![
                Cell::from("STATUS"),
                Cell::from("WORKSPACE"),
                Cell::from("PEER"),
            ],
            vec![
                Constraint::Length(9),
                Constraint::Length(12),
                Constraint::Min(12),
            ],
            peer_w,
        )
    } else {
        let fixed = 10 + 2;
        let peer_w = inner_w.saturating_sub(fixed).max(12);
        (
            vec![Cell::from("STATUS"), Cell::from("PEER")],
            vec![Constraint::Length(10), Constraint::Min(12)],
            peer_w,
        )
    };

    let rows: Vec<Row> = model
        .peers
        .rows
        .iter()
        .enumerate()
        .map(|(idx, row)| {
            let selected = idx == model.peers.cursor;
            let (base, suffix) = &parts[idx];
            let status_text = format!("{}{}", if selected { ">" } else { "" }, row.status);
            let label = fit_peer_label(base, suffix.as_deref(), peer_col_w);
            let status_cell =
                Cell::from(status_text).style(model.theme.peer_status(row.status.as_str()));
            if show_full {
                let ws = workspace_cell(row, &ws_labels);
                let active = peer_activity_age(row.last_activity_ms, model.peers.now_unix_ms);
                let sub = row
                    .subagents
                    .map_or_else(|| "-".to_owned(), |n| n.to_string());
                Row::new(vec![
                    status_cell,
                    Cell::from(truncate_ellipsis(&ws, 14)),
                    Cell::from(label),
                    Cell::from(active),
                    Cell::from(sub),
                ])
            } else if model.all {
                let ws = workspace_cell(row, &ws_labels);
                Row::new(vec![
                    status_cell,
                    Cell::from(truncate_ellipsis(&ws, 12)),
                    Cell::from(label),
                ])
            } else {
                Row::new(vec![status_cell, Cell::from(label)])
            }
        })
        .collect();

    let table = Table::new(rows, widths)
        .header(Row::new(headers))
        .column_spacing(2)
        .row_highlight_style(model.theme.selected_row(true));
    let mut state = TableState::default().with_selected(Some(model.peers.cursor));
    frame.render_stateful_widget(table, table_area, &mut state);
    if show_bar {
        let bar_area = Rect {
            x: inner.right() - 1,
            y: table_area.y + 1,
            width: 1,
            height: table_area.height.saturating_sub(1),
        };
        let mut bar_state = ScrollbarState::new(total)
            .position(state.offset())
            .viewport_content_length(viewport);
        let scrollbar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
            .thumb_style(model.theme.scrollbar_thumb())
            .track_style(model.theme.scrollbar_track());
        frame.render_stateful_widget(scrollbar, bar_area, &mut bar_state);
    }
}

fn workspace_cell(row: &PeerRow, labels: &BTreeMap<String, String>) -> String {
    row.workspace_key
        .as_ref()
        .and_then(|key| labels.get(key))
        .cloned()
        .or_else(|| row.workspace_label.clone())
        .unwrap_or_else(|| "-".to_owned())
}

fn render_peer_detail(model: &Model, frame: &mut Frame, area: Rect, overlay: bool) {
    let (mut title, lines) = peer_detail_content(model);
    let (inner, show_bar, content_area, viewport, total, max_scroll) =
        detail_layout_metrics(model, area, &lines, overlay);
    let scroll = model.peers.detail_scroll.min(max_scroll);
    if viewport > 0 && total > viewport {
        title.push_str(&format!("  {}/{}", usize::from(scroll) + 1, total));
    }
    let block = Block::bordered()
        .title(title)
        .title_style(model.theme.pane_title(overlay))
        .border_style(model.theme.pane_border(overlay));
    frame.render_widget(block, area);
    let paragraph = Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .scroll((scroll, 0));
    frame.render_widget(paragraph, content_area);
    if show_bar {
        let bar_area = Rect {
            x: inner.right() - 1,
            width: 1,
            ..inner
        };
        let mut state = ScrollbarState::new(total)
            .position(usize::from(scroll))
            .viewport_content_length(viewport);
        let scrollbar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
            .thumb_style(model.theme.scrollbar_thumb())
            .track_style(model.theme.scrollbar_track());
        frame.render_stateful_widget(scrollbar, bar_area, &mut state);
    }
}

pub(in crate::board) fn peer_detail_content(model: &Model) -> (String, Vec<Line<'static>>) {
    let Some(row) = model.selected_peer() else {
        let mut lines = vec![Line::from("no peer selected")];
        append_other_message_state(model, None, &mut lines);
        return ("Peer detail".to_owned(), lines);
    };
    let ws_labels = model.peer_workspace_labels();
    let label = model.peer_display_label(model.peers.cursor);
    let peer_ref = row.peer_ref.as_deref();
    let mut lines = vec![
        field("title", Some(label.clone())),
        field("status", Some(row.status.clone())),
    ];
    if let Some(pending) = &model.peers.pending_send
        && peer_ref == Some(pending.peer_ref.as_str())
    {
        lines.push(Line::styled(
            format!("message pending for {}", pending.label),
            model.theme.stale(),
        ));
    }
    if let Some(warning) = &model.peers.disconnect_warning
        && peer_ref == Some(warning.peer_ref.as_str())
    {
        lines.push(Line::styled(
            format!("message unconfirmed: {}", warning.warning),
            model.theme.peer_outcome_style("unconfirmed"),
        ));
    }
    if let Some(record) = &model.peers.last_result
        && peer_ref == Some(record.binding.peer_ref.as_str())
    {
        append_result_lines(model.theme, &record.result, &mut lines);
    }
    lines.push(field(
        "workspace",
        row.workspace_key
            .as_ref()
            .and_then(|key| ws_labels.get(key))
            .cloned()
            .or_else(|| row.workspace_label.clone()),
    ));
    lines.push(field(
        "last activity",
        row.last_activity_ms
            .map(|ts| peer_activity_age(Some(ts), model.peers.now_unix_ms)),
    ));
    lines.push(field("subagents", row.subagents.map(|n| n.to_string())));
    lines.push(field(
        "addressable",
        Some(if row.peer_ref.is_some() {
            "yes".to_owned()
        } else {
            "no (missing session identity)".to_owned()
        }),
    ));
    append_other_message_state(model, peer_ref, &mut lines);
    (format!("Peer  {}", truncate_ellipsis(&label, 28)), lines)
}

fn append_other_message_state(
    model: &Model,
    selected_ref: Option<&str>,
    lines: &mut Vec<Line<'static>>,
) {
    if let Some(pending) = &model.peers.pending_send
        && selected_ref != Some(pending.peer_ref.as_str())
    {
        lines.push(Line::styled(
            format!("other message pending: {}", pending.label),
            model.theme.stale(),
        ));
    }
    if let Some(warning) = &model.peers.disconnect_warning
        && selected_ref != Some(warning.peer_ref.as_str())
    {
        lines.push(Line::styled(
            format!(
                "last message to {} unconfirmed: {}",
                warning.label, warning.warning
            ),
            model.theme.peer_outcome_style("unconfirmed"),
        ));
    }
    if let Some(record) = &model.peers.last_result
        && selected_ref != Some(record.binding.peer_ref.as_str())
    {
        lines.push(Line::from(format!(
            "last message to {}: {}",
            record.binding.label,
            result_summary(&record.result)
        )));
    }
}

fn append_result_lines(theme: Theme, result: &PeerMessageResult, lines: &mut Vec<Line<'static>>) {
    match result {
        PeerMessageResult::Outcome(PeerOutcome::Replied { reply, truncated }) => {
            let heading = if *truncated {
                "outcome replied (truncated)"
            } else {
                "outcome replied"
            };
            lines.push(Line::styled(heading, theme.peer_outcome_style("replied")));
            if reply.is_empty() {
                lines.push(Line::from("(no reply text)"));
            } else {
                for line in reply.split('\n') {
                    lines.push(Line::from(line.to_owned()));
                }
            }
        }
        PeerMessageResult::Outcome(PeerOutcome::NoReply { reason }) => {
            lines.push(Line::styled(
                format!("outcome no_reply ({reason})"),
                theme.peer_outcome_style("no_reply"),
            ));
            lines.push(Line::from("peer accepted message without sending a reply"));
        }
        PeerMessageResult::Outcome(PeerOutcome::Rejected { reason, detail }) => {
            lines.push(Line::styled(
                format!("outcome rejected ({reason})"),
                theme.peer_outcome_style("rejected"),
            ));
            lines.push(Line::from(detail.clone()));
        }
        PeerMessageResult::Outcome(PeerOutcome::Unconfirmed { reason, warning }) => {
            lines.push(Line::styled(
                format!("outcome unconfirmed ({reason})"),
                theme.peer_outcome_style("unconfirmed"),
            ));
            lines.push(Line::from(warning.clone()));
        }
        PeerMessageResult::Error { code, message } => {
            lines.push(Line::styled(
                format!("message failed ({code})"),
                theme.peer_outcome_style("error"),
            ));
            lines.push(Line::from(message.clone()));
        }
    }
}

fn result_summary(result: &PeerMessageResult) -> String {
    match result {
        PeerMessageResult::Outcome(PeerOutcome::Replied {
            truncated: true, ..
        }) => "replied (truncated)".to_owned(),
        PeerMessageResult::Outcome(PeerOutcome::Replied {
            truncated: false, ..
        }) => "replied".to_owned(),
        PeerMessageResult::Outcome(PeerOutcome::NoReply { reason }) => {
            format!("no_reply ({reason})")
        }
        PeerMessageResult::Outcome(PeerOutcome::Rejected { reason, .. }) => {
            format!("rejected ({reason})")
        }
        PeerMessageResult::Outcome(PeerOutcome::Unconfirmed { reason, .. }) => {
            format!("unconfirmed ({reason}) — do not repeat")
        }
        PeerMessageResult::Error { code, .. } => format!("error ({code})"),
    }
}

fn render_peer_footer(model: &Model, frame: &mut Frame, area: Rect) {
    if let (Some(editor), Some(binding)) = (&model.peers.input, &model.peers.input_binding) {
        render_peer_editor(model, frame, area, editor, binding);
        return;
    }
    let mut priority = Vec::new();
    if let Some(feedback) = &model.peers.feedback {
        priority.push(feedback.clone());
    }
    if let Some(pending) = &model.peers.pending_send {
        priority.push(format!(
            "pending: {}",
            truncate_ellipsis(&pending.label, 24)
        ));
    }
    if let Some(warning) = &model.peers.disconnect_warning {
        priority.push(format!(
            "{} unconfirmed — do not repeat",
            truncate_ellipsis(&warning.label, 20)
        ));
    } else if let Some(record) = &model.peers.last_result {
        priority.push(format!(
            "{} {}",
            truncate_ellipsis(&record.binding.label, 20),
            result_summary(&record.result)
        ));
    }
    let mut secondary = Vec::new();
    if model.peers.stale || !model.peers.fresh {
        if model.peers.load_state == PeersLoadState::Failed {
            secondary.push("stale (messaging disabled)".to_owned());
        } else if !model.connection.connected {
            secondary.push("offline (messaging disabled)".to_owned());
        }
    }
    let hints = footer_hints(model);
    let text = pack_footer(
        usize::from(area.width),
        &priority,
        &secondary,
        &hints,
        Some("? help"),
    );
    frame.render_widget(Paragraph::new(text), area);
}

fn render_peer_editor(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    editor: &TextEditor,
    binding: &PeerBinding,
) {
    let suffix = format!(
        "  peer {}  {}L {}B",
        truncate_ellipsis(&binding.label, 24),
        editor.line_count(),
        editor.byte_len()
    );
    let short_suffix = format!("  peer {}", truncate_ellipsis(&binding.label, 12));
    render_editor_line(
        model,
        frame,
        area,
        "message: ",
        &suffix,
        &short_suffix,
        editor,
    );
}
