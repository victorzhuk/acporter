use std::collections::BTreeMap;

use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Paragraph, Scrollbar, ScrollbarOrientation, ScrollbarState, Wrap},
};

use crate::{
    board::{
        data::{Finding, WorkerRow},
        model::{Focus, Model},
    },
    telemetry::rfc3339,
};

use super::{
    format::{
        age_ms, bytes, cpu_util, field, hhmmss, last_turn_text, read_only_text, resource_field,
        worker_state,
    },
    layout::{min_width, wrapped_line_count},
};

fn inspector_layout_metrics(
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

pub(in crate::board) fn inspector_max_scroll(
    model: &Model,
    area: Rect,
    lines: &[Line<'_>],
    overlay: bool,
) -> u16 {
    inspector_layout_metrics(model, area, lines, overlay).5
}

pub(super) fn render_inspector(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    labels: &BTreeMap<String, String>,
    overlay: bool,
) {
    let (mut title, lines) = inspector_content(model, labels);
    let (inner, show_bar, content_area, viewport, total, max_scroll) =
        inspector_layout_metrics(model, area, &lines, overlay);
    let scroll = model.main.inspector.scroll.min(max_scroll);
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

/// The inspector body: the focused worker or finding, or a neutral
/// hint when the cursor sits on a controller header or nothing.
pub(in crate::board) fn inspector_content(
    model: &Model,
    labels: &BTreeMap<String, String>,
) -> (String, Vec<Line<'static>>) {
    match model.main.focus {
        Focus::Workers => match model.selected_row() {
            Some(row) => (
                format!("Worker {}", row.id),
                worker_inspector(model, row, labels),
            ),
            None => (
                "Inspector".to_owned(),
                vec![
                    Line::from("no worker selected"),
                    Line::from("Enter folds a controller header"),
                ],
            ),
        },
        Focus::Findings => match model.live.main_findings.get(model.main.finding_cursor) {
            Some(finding) => ("Finding".to_owned(), finding_inspector(finding, labels)),
            None => (
                "Inspector".to_owned(),
                vec![Line::from("no finding selected")],
            ),
        },
    }
}

/// One worker's full live detail: identity, timing, resources,
/// per-worker ACP traffic, tool counts, matching findings by
/// `(instance, id)`, and control activity. Legacy daemons render
/// unavailable measurements as `n/a`.
fn worker_inspector(
    model: &Model,
    row: &WorkerRow,
    labels: &BTreeMap<String, String>,
) -> Vec<Line<'static>> {
    let mut lines = vec![
        field("agent", row.agent.clone()),
        field("role", row.role.clone()),
        field("model", row.model.clone()),
        field("provider", row.provider.clone()),
        field("effort", row.effort.clone()),
        field("mode", row.mode.clone()),
        resource_field("read only", Some(read_only_text(row.read_only))),
    ];
    if model.all {
        let label = row
            .workspace
            .as_ref()
            .and_then(|key| labels.get(key))
            .cloned();
        lines.push(field("workspace", label));
    }
    lines.push(field("source", row.source.clone()));
    lines.push(field("controller", row.controller.clone()));
    lines.push(field("state", Some(worker_state(row))));
    lines.push(resource_field("uptime", row.uptime_ms.map(age_ms)));
    lines.push(field("turn age", row.turn_ms.map(age_ms)));
    lines.push(field("permission wait", row.wait_ms.map(age_ms)));
    lines.push(field("last activity", row.activity_ms.map(age_ms)));
    lines.push(resource_field(
        "turns",
        row.turns.map(|turns| turns.to_string()),
    ));
    lines.push(resource_field(
        "last turn",
        Some(last_turn_text(row.last_turn_ms)),
    ));
    lines.push(field("last outcome", row.outcome.clone()));
    lines.push(resource_field("memory", row.memory.map(bytes)));
    lines.push(resource_field(
        "cpu time",
        row.cpu_time.map(|usec| age_ms(usec / 1000)),
    ));
    lines.push(resource_field("cpu util", row.cpu_util.map(cpu_util)));
    lines.push(resource_field(
        "resource sample age",
        row.resource_age.map(age_ms),
    ));
    lines.push(field("resource state", row.resource_state.clone()));
    match row.acp_traffic {
        Some([in_bytes, in_frames, out_bytes, out_frames]) => {
            lines.push(Line::from(format!(
                "acp in {}/{}f  out {}/{}f",
                bytes(in_bytes),
                in_frames,
                bytes(out_bytes),
                out_frames,
            )));
        }
        None => lines.push(resource_field("acp traffic", None)),
    }
    match &row.tools {
        Some(tools) if tools.is_empty() => lines.push(Line::from("tools none")),
        Some(tools) => {
            for (key, count) in tools {
                lines.push(Line::from(format!("tools {key} {count}")));
            }
        }
        None => lines.push(resource_field("tools", None)),
    }
    let matching: Vec<&Finding> = model
        .live
        .main_findings
        .iter()
        .filter(|finding| {
            finding
                .worker_ref
                .as_ref()
                .is_some_and(|(instance, id)| instance == &model.live.instance && *id == row.id)
        })
        .collect();
    if !matching.is_empty() {
        lines.push(Line::from(format!("findings {}", matching.len())));
        for finding in matching {
            lines.push(Line::from(format!(
                "finding {} {} {}",
                hhmmss(finding.at),
                finding.severity,
                finding.rule,
            )));
        }
    }
    if model.control.target == Some(row.id)
        && let Some(activity) = &model.control.activity
    {
        lines.push(field("activity", Some(activity.clone())));
    }
    if let Some((worker, note)) = &model.control.permission_note
        && *worker == row.id
    {
        lines.push(Line::from(note.clone()));
    }
    if let Some((worker, note)) = &model.control.note
        && *worker == row.id
    {
        lines.push(Line::from(note.clone()));
    }
    lines
}

/// One finding's detail: detector, rule, severity, time, attribution,
/// and the numeric evidence sorted by key.
fn finding_inspector(finding: &Finding, labels: &BTreeMap<String, String>) -> Vec<Line<'static>> {
    let mut lines = vec![
        field("time", Some(rfc3339(u128::from(finding.at) * 1000))),
        field("detector", Some(finding.detector.clone())),
        field("rule", Some(finding.rule.clone())),
        field("severity", Some(finding.severity.clone())),
        field("source", finding.source.clone()),
    ];
    if let Some(agent) = &finding.agent {
        lines.push(field("agent", Some(agent.clone())));
    }
    if let Some(controller) = &finding.controller {
        lines.push(field("controller", Some(controller.clone())));
    }
    let workspace = finding
        .workspace
        .as_ref()
        .map(|key| labels.get(key).cloned().unwrap_or_else(|| key.clone()));
    lines.push(field("workspace", workspace));
    if let Some((instance, id)) = &finding.worker_ref {
        lines.push(field("workerRef", Some(format!("{id} on {instance}"))));
    }
    for (key, value) in &finding.evidence {
        lines.push(Line::from(format!("evidence {key}={value}")));
    }
    lines
}
