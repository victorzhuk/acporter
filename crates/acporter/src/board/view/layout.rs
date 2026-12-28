use std::collections::VecDeque;

use ratatui::{
    layout::{Constraint, Layout, Rect},
    text::{Line, Span},
};
use unicode_segmentation::UnicodeSegmentation;

use crate::board::{
    data::Engine,
    model::{InspectorSplit, Model},
};

pub(in crate::board) const MIN_WIDTH: u16 = 46;
pub(in crate::board) const MIN_WIDTH_ALL: u16 = 52;
pub(in crate::board) const MIN_HEIGHT: u16 = 10;

pub(in crate::board) fn min_width(all: bool) -> u16 {
    if all { MIN_WIDTH_ALL } else { MIN_WIDTH }
}

fn wrapped_line_rows(line: &Line<'_>, width: usize) -> usize {
    let mut wrapped = 0usize;
    let mut pending_line = false;
    let mut line_width = 0usize;
    let mut word = false;
    let mut word_width = 0usize;
    let mut pending_whitespace = VecDeque::new();
    let mut whitespace_width = 0usize;
    let mut non_whitespace_previous = false;
    for span in &line.spans {
        for symbol in span.content.graphemes(true) {
            let is_whitespace = symbol == "\u{200b}"
                || (symbol != "\u{00a0}" && symbol.chars().all(char::is_whitespace));
            let symbol_width = Span::raw(symbol).width();
            if symbol_width > width {
                continue;
            }
            let word_found = non_whitespace_previous && is_whitespace;
            let untrimmed_overflow = !pending_line
                && word_width
                    .saturating_add(whitespace_width)
                    .saturating_add(symbol_width)
                    > width;
            if word_found || untrimmed_overflow {
                pending_line |= !pending_whitespace.is_empty() || word;
                line_width = line_width.saturating_add(whitespace_width);
                pending_whitespace.clear();
                whitespace_width = 0;
                line_width = line_width.saturating_add(word_width);
                word = false;
                word_width = 0;
            }
            let line_full = line_width >= width;
            let pending_word_overflow = symbol_width > 0
                && line_width
                    .saturating_add(whitespace_width)
                    .saturating_add(word_width)
                    >= width;
            if line_full || pending_word_overflow {
                let mut remaining_width = width.saturating_sub(line_width);
                wrapped += 1;
                pending_line = false;
                line_width = 0;
                while let Some(front) = pending_whitespace.front().copied() {
                    if front > remaining_width {
                        break;
                    }
                    whitespace_width = whitespace_width.saturating_sub(front);
                    remaining_width = remaining_width.saturating_sub(front);
                    pending_whitespace.pop_front();
                }
                if is_whitespace && pending_whitespace.is_empty() {
                    continue;
                }
            }
            if is_whitespace {
                whitespace_width = whitespace_width.saturating_add(symbol_width);
                pending_whitespace.push_back(symbol_width);
            } else {
                word_width = word_width.saturating_add(symbol_width);
                word = true;
            }
            non_whitespace_previous = !is_whitespace;
        }
    }
    pending_line |= !pending_whitespace.is_empty() || word;
    if pending_line {
        wrapped += 1;
    } else if wrapped == 0 {
        wrapped = 1;
    }
    wrapped
}

pub(in crate::board) fn wrapped_line_count(lines: &[Line<'_>], width: usize) -> usize {
    if width == 0 {
        return 0;
    }
    lines
        .iter()
        .map(|line| wrapped_line_rows(line, width))
        .sum()
}

pub(in crate::board) struct MainLayout {
    pub(in crate::board) footer: Rect,
    pub(in crate::board) fits_right: bool,
    pub(in crate::board) fits_bottom: bool,
    pub(in crate::board) effective_split: Option<InspectorSplit>,
    pub(in crate::board) overlay: bool,
    pub(in crate::board) workers: Option<Rect>,
    pub(in crate::board) findings: Option<Rect>,
    pub(in crate::board) findings_compact: bool,
    pub(in crate::board) findings_visible: bool,
    pub(in crate::board) inspector: Option<Rect>,
}

/// The inspector pane width of a Right split: about two fifths of the
/// content, at least 34 columns, never squeezing the workers table below
/// its floor.
pub(in crate::board) fn inspector_width(content_width: u16, all: bool) -> u16 {
    let floor = if all { 80 } else { 66 };
    let share = content_width * 2 / 5;
    share.clamp(34, content_width.saturating_sub(floor).max(34))
}

pub(in crate::board) fn status_lines(model: &Model) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(error) = &model.connection.connect_error {
        lines.push(error.clone());
    }
    if let Some(error) = &model.connection.snapshot_error {
        lines.push(error.clone());
    }
    if let Some(state) = &model.live.history_state
        && state != "ok"
    {
        lines.push(format!(
            "history {state}: {}",
            model.live.history_error.as_deref().unwrap_or("-")
        ));
    }
    if let Some(exporter) = &model.live.exporter
        && (exporter.failed > 0
            || exporter.rejected > 0
            || exporter.partial > 0
            || exporter.last_error.is_some())
    {
        lines.push(format!(
            "export {}: failed {} rejected {} partial {}: {}",
            exporter.mode,
            exporter.failed,
            exporter.rejected,
            exporter.partial,
            exporter.last_error.as_deref().unwrap_or("-"),
        ));
    }
    if let Some(line) = engines_line(model) {
        lines.push(line);
    }
    lines.truncate(2);
    lines
}

fn engines_line(model: &Model) -> Option<String> {
    let shown: Vec<&Engine> = model
        .live
        .engines
        .iter()
        .filter(|engine| {
            engine.state != "ready"
                || engine.restarts > 0
                || engine.rejected > 0
                || engine.throttled > 0
        })
        .collect();
    if shown.is_empty() {
        return None;
    }
    let mut parts: Vec<String> = shown
        .iter()
        .take(4)
        .map(|engine| {
            let mut part = format!("{}={}", engine.name, engine.state);
            if engine.restarts > 0 {
                part.push_str(&format!(" restarts {}", engine.restarts));
            }
            if engine.rejected > 0 {
                part.push_str(&format!(" rejected {}", engine.rejected));
            }
            if engine.throttled > 0 {
                part.push_str(&format!(" throttled {}", engine.throttled));
            }
            part
        })
        .collect();
    if shown.len() > 4 {
        parts.push(format!("(+{} more)", shown.len() - 4));
    }
    Some(format!("engines: {}", parts.join("; ")))
}

pub(in crate::board) fn main_layout(model: &Model, area: Rect) -> Option<MainLayout> {
    let minimum = if model.all { MIN_WIDTH_ALL } else { MIN_WIDTH };
    if area.width < minimum || area.height < MIN_HEIGHT {
        return None;
    }
    let status_count = status_lines(model).len();
    let header_rows = u16::try_from(3 + status_count).unwrap_or(u16::MAX);
    let body = Rect {
        x: area.x,
        y: area.y + header_rows,
        width: area.width,
        height: area.height.saturating_sub(header_rows + 1),
    };
    let footer = Rect::new(area.x, area.y + area.height - 1, area.width, 1);
    let min_right = if model.all { 114 } else { 100 };
    let fits_right = body.width >= min_right;
    let fits_bottom = body.height >= 11;
    let underlying_split = if model.main.inspector.visible {
        model.preferred_split(fits_right, fits_bottom)
    } else {
        None
    };
    let (underlying_workers, underlying_inspector) = match underlying_split {
        Some(InspectorSplit::Right) => {
            let width = inspector_width(body.width, model.all);
            (
                Rect {
                    width: body.width - width,
                    ..body
                },
                Some(Rect {
                    x: body.x + body.width - width,
                    width,
                    ..body
                }),
            )
        }
        Some(InspectorSplit::Bottom) => (
            Rect {
                height: body.height - 7,
                ..body
            },
            Some(Rect {
                y: body.y + body.height - 7,
                height: 7,
                ..body
            }),
        ),
        None => (body, None),
    };
    let findings_rows = if model.live.main_findings.is_empty() {
        u16::from(underlying_workers.height > 4)
    } else if underlying_workers.height >= 9 {
        5
    } else if underlying_workers.height >= 5 {
        1
    } else {
        0
    };
    let findings_visible = findings_rows > 0 && !model.live.main_findings.is_empty();
    if model.main.inspector.overlay {
        return Some(MainLayout {
            footer,
            fits_right,
            fits_bottom,
            effective_split: None,
            overlay: true,
            workers: None,
            findings: None,
            findings_compact: false,
            findings_visible,
            inspector: Some(body),
        });
    }
    let (workers, findings) = if findings_rows == 0 {
        (Some(underlying_workers), None)
    } else {
        let chunks = Layout::vertical([Constraint::Min(4), Constraint::Length(findings_rows)])
            .split(underlying_workers);
        (Some(chunks[0]), Some(chunks[1]))
    };
    let findings_compact = findings_rows == 1 && !model.live.main_findings.is_empty();
    Some(MainLayout {
        footer,
        fits_right,
        fits_bottom,
        effective_split: underlying_split,
        overlay: false,
        workers,
        findings,
        findings_compact,
        findings_visible,
        inspector: underlying_inspector,
    })
}

pub(in crate::board) struct PeersLayout {
    pub(in crate::board) footer: Rect,
    pub(in crate::board) effective_split: Option<InspectorSplit>,
    pub(in crate::board) overlay: bool,
    pub(in crate::board) list: Option<Rect>,
    pub(in crate::board) detail: Option<Rect>,
}

pub(in crate::board) fn peer_status_lines(model: &Model) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(warning) = &model.peers.disconnect_warning {
        lines.push(format!("{} — {}", warning.label, warning.warning));
    }
    if let Some(error) = &model.peers.error {
        lines.push(error.clone());
    }
    if let Some(error) = &model.connection.connect_error {
        lines.push(error.clone());
    }
    lines
}

pub(in crate::board) fn peers_layout(model: &Model, area: Rect) -> Option<PeersLayout> {
    let minimum = if model.all { MIN_WIDTH_ALL } else { MIN_WIDTH };
    if area.width < minimum || area.height < MIN_HEIGHT {
        return None;
    }
    let header_rows = u16::try_from(1 + peer_status_lines(model).len()).unwrap_or(u16::MAX);
    let body = Rect {
        x: area.x,
        y: area.y + header_rows,
        width: area.width,
        height: area.height.saturating_sub(header_rows + 1),
    };
    let footer = Rect::new(area.x, area.y + area.height - 1, area.width, 1);
    let min_right = if model.all { 114 } else { 100 };
    let effective_split = if body.width >= min_right {
        Some(InspectorSplit::Right)
    } else if body.height >= 11 {
        Some(InspectorSplit::Bottom)
    } else {
        None
    };
    if model.peers.detail_overlay {
        return Some(PeersLayout {
            footer,
            effective_split: None,
            overlay: true,
            list: None,
            detail: Some(body),
        });
    }
    let (list, detail) = match effective_split {
        Some(InspectorSplit::Right) => {
            let width = inspector_width(body.width, model.all);
            (
                Some(Rect {
                    width: body.width - width,
                    ..body
                }),
                Some(Rect {
                    x: body.x + body.width - width,
                    width,
                    ..body
                }),
            )
        }
        Some(InspectorSplit::Bottom) => (
            Some(Rect {
                height: body.height - 7,
                ..body
            }),
            Some(Rect {
                y: body.y + body.height - 7,
                height: 7,
                ..body
            }),
        ),
        None => (Some(body), None),
    };
    Some(PeersLayout {
        footer,
        effective_split,
        overlay: false,
        list,
        detail,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::board::tests::{f8, model_with_f8, page_value};

    #[test]
    fn wrapped_line_count_matches_paragraph_styles_unicode_and_trim() {
        let styled = Line::from(vec![Span::raw("abc"), Span::raw("d ")]);
        assert_eq!(wrapped_line_count(&[styled], 4), 1);
        assert_eq!(wrapped_line_count(&[Line::raw("   ab")], 3), 2);
        assert_eq!(wrapped_line_count(&[Line::raw("界界")], 1), 1);
        assert_eq!(wrapped_line_count(&[Line::raw("éé")], 1), 2);
        assert_eq!(wrapped_line_count(&[Line::raw("anything")], 0), 0);
    }

    #[test]
    fn pure_layout_handles_minimum_bounds_splits_and_overlay_findings_visibility() {
        let (mut ws, _) = model_with_f8();
        ws.apply_feed(
            ws.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        assert!(main_layout(&ws, Rect::new(0, 0, 45, 10)).is_none());
        assert!(main_layout(&ws, Rect::new(0, 0, 46, 9)).is_none());
        let min_ws = main_layout(&ws, Rect::new(0, 0, 46, 10)).expect("46x10 fits");
        assert!(!min_ws.fits_right);
        assert!(!min_ws.fits_bottom);
        assert_eq!(min_ws.effective_split, None);
        assert!(min_ws.findings_visible);
        assert!(min_ws.findings_compact);
        assert_eq!(min_ws.inspector, None);

        let wide = main_layout(&ws, Rect::new(0, 0, 120, 40)).expect("120x40 fits");
        assert!(wide.fits_right);
        assert!(wide.fits_bottom);
        assert_eq!(wide.effective_split, Some(InspectorSplit::Right));
        assert!(wide.findings_visible);
        assert!(!wide.findings_compact);
        assert!(wide.inspector.is_some());
        assert_eq!(wide.inspector.map(|r| r.height.saturating_sub(2)), Some(34));

        ws.main.inspector.overlay = true;
        let overlay = main_layout(&ws, Rect::new(0, 0, 46, 10)).expect("overlay fits 46x10");
        assert!(overlay.overlay);
        assert!(overlay.findings_visible);
        assert_eq!(overlay.workers, None);
        assert_eq!(overlay.findings, None);
        assert_eq!(
            overlay.inspector.map(|r| r.height.saturating_sub(2)),
            Some(4)
        );

        let mut all = Model::new(true);
        assert!(main_layout(&all, Rect::new(0, 0, 51, 10)).is_none());
        assert!(main_layout(&all, Rect::new(0, 0, 52, 9)).is_none());
        let min_all = main_layout(&all, Rect::new(0, 0, 52, 10)).expect("52x10 fits");
        assert!(!min_all.fits_right);
        assert!(!min_all.fits_bottom);
        assert_eq!(min_all.effective_split, None);
        all.main.inspector.overlay = false;
        assert_eq!(min_all.inspector, None);
    }

    #[test]
    fn two_status_lines_keep_workers_when_empty_findings_have_no_row() {
        let (mut ws, _) = model_with_f8();
        ws.connection.connect_error = Some("status one".to_owned());
        ws.connection.snapshot_error = Some("status two".to_owned());
        assert_eq!(status_lines(&ws).len(), 2);
        let wide = main_layout(&ws, Rect::new(0, 0, 46, 10)).expect("46x10 fits");
        assert_eq!(wide.workers, Some(Rect::new(0, 5, 46, 4)));
        assert_eq!(wide.findings, None);
        assert_eq!(wide.footer, Rect::new(0, 9, 46, 1));
        let room = main_layout(&ws, Rect::new(0, 0, 46, 11)).expect("46x11 fits");
        assert_eq!(room.workers, Some(Rect::new(0, 5, 46, 4)));
        assert_eq!(room.findings, Some(Rect::new(0, 9, 46, 1)));

        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        all.connection.connect_error = Some("status one".to_owned());
        all.connection.snapshot_error = Some("status two".to_owned());
        let min_all = main_layout(&all, Rect::new(0, 0, 52, 10)).expect("52x10 fits");
        assert_eq!(min_all.workers, Some(Rect::new(0, 5, 52, 4)));
        assert_eq!(min_all.findings, None);
        assert_eq!(min_all.footer, Rect::new(0, 9, 52, 1));
    }

    #[test]
    fn peer_status_lines_keep_disconnect_peer_and_connect_errors_with_sized_rows() {
        use crate::board::model::PeerDisconnectWarning;

        let mut model = Model::new(false);
        model.peers.disconnect_warning = Some(PeerDisconnectWarning {
            peer_ref: "p-live".to_owned(),
            label: "live-peer".to_owned(),
            warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
        });
        model.peers.error = Some("mesh: peer list failed".to_owned());
        model.connection.connect_error = Some("daemon: offline".to_owned());
        let lines = peer_status_lines(&model);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[0].contains("live-peer") && lines[0].contains("unconfirmed"),
            "{lines:?}"
        );
        assert_eq!(lines[1], "mesh: peer list failed");
        assert_eq!(lines[2], "daemon: offline");
        let layout = peers_layout(&model, Rect::new(0, 0, 46, 12)).expect("46x12 peers fits");
        assert_eq!(layout.footer, Rect::new(0, 11, 46, 1));
        let list = layout.list.expect("narrow peers list");
        assert_eq!(list.y, 4, "header plus three status rows precede the body");
        assert_eq!(list.height, 7, "12 rows minus 4 header rows and 1 footer");
        assert_eq!(layout.detail, None);
    }
}
