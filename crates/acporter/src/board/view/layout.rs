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

pub(in crate::board) fn wrapped_line_count(lines: &[Line<'_>], width: usize) -> usize {
    if width == 0 {
        return 0;
    }
    let mut total = 0usize;
    for line in lines {
        let mut col = 0usize;
        let mut rows = 1usize;
        for span in &line.spans {
            for word in span.content.split_inclusive(' ') {
                let word_w = Span::raw(word).width();
                if col > 0 && col + word_w > width {
                    rows += 1;
                    col = 0;
                }
                if word_w > width {
                    for g in word.graphemes(true) {
                        let gw = Span::raw(g).width();
                        if col > 0 && col + gw > width {
                            rows += 1;
                            col = 0;
                        }
                        col += gw;
                    }
                } else {
                    col += word_w;
                }
            }
        }
        total += rows;
    }
    total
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
        1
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
    if let Some(warning) = &model.peers.disconnect_warning {
        return vec![format!("{} — {}", warning.label, warning.warning)];
    }
    if let Some(error) = &model.peers.error {
        return vec![error.clone()];
    }
    if let Some(error) = &model.connection.connect_error {
        return vec![error.clone()];
    }
    Vec::new()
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
    use super::*;
    use crate::board::tests::{model_with_f8, page_value};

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
}
