use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Block, Paragraph, Scrollbar, ScrollbarOrientation, ScrollbarState, Wrap},
};

use crate::board::{
    keys::{KEYS, KeyAvailability, KeyContext, footer_hints, pack_footer},
    model::Model,
};

use super::layout::{min_width, wrapped_line_count};

pub(in crate::board) fn help_lines(model: &Model) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for context in KeyContext::ORDER {
        if !lines.is_empty() {
            lines.push(Line::from(""));
        }
        lines.push(Line::styled(context.title(), model.theme.group_header()));
        for spec in KEYS.iter().filter(|spec| spec.context == context) {
            let suffix = match (spec.available)(model) {
                KeyAvailability::Available => String::new(),
                KeyAvailability::Unavailable(reason) => format!(" [unavailable: {reason}]"),
                KeyAvailability::Hidden => " [not active]".to_owned(),
            };
            lines.push(Line::from(format!(
                "  {:<26} {}{}",
                spec.key_label, spec.description, suffix
            )));
        }
    }
    lines
}

pub(in crate::board) fn help_max_scroll(model: &Model, width: u16, height: u16) -> u16 {
    let lines = help_lines(model);
    let body_h = height.saturating_sub(1);
    let inner_h = usize::from(body_h.saturating_sub(2)).max(1);
    let inner_w = usize::from(width.saturating_sub(2)).max(1);
    let total_plain = wrapped_line_count(&lines, inner_w);
    let content_w = if total_plain > inner_h && width > min_width(model.all) {
        inner_w.saturating_sub(1).max(1)
    } else {
        inner_w
    };
    let total = wrapped_line_count(&lines, content_w);
    u16::try_from(total.saturating_sub(inner_h)).unwrap_or(u16::MAX)
}

pub(super) fn render_help(model: &Model, frame: &mut Frame, area: Rect) {
    let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
    let pane = chunks[0];
    let footer_area = chunks[1];
    let lines = help_lines(model);
    let inner = Rect {
        x: pane.x + 1,
        y: pane.y + 1,
        width: pane.width.saturating_sub(2),
        height: pane.height.saturating_sub(2),
    };
    let viewport = usize::from(inner.height);
    let total_plain = wrapped_line_count(&lines, usize::from(inner.width));
    let overflow = viewport > 0 && total_plain > viewport;
    let show_bar = overflow && pane.width > min_width(model.all) && inner.width > 1;
    let content_area = if show_bar {
        Rect {
            width: inner.width - 1,
            ..inner
        }
    } else {
        inner
    };
    let total = wrapped_line_count(&lines, usize::from(content_area.width));
    let max_scroll = u16::try_from(total.saturating_sub(viewport)).unwrap_or(u16::MAX);
    let scroll = model.help.scroll.min(max_scroll);
    let title = if viewport > 0 && total > viewport {
        format!("Key Help  {}/{}", usize::from(scroll) + 1, total)
    } else {
        "Key Help".to_owned()
    };
    let block = Block::bordered()
        .title(title)
        .title_style(model.theme.pane_title(true))
        .border_style(model.theme.pane_border(true));
    frame.render_widget(block, pane);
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
    let hints = footer_hints(model);
    let footer = pack_footer(usize::from(footer_area.width), &[], &[], &hints, None);
    frame.render_widget(Paragraph::new(footer), footer_area);
}
