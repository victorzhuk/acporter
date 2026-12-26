use std::collections::BTreeMap;

use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    text::{Line, Span},
    widgets::{Block, Cell, List, ListState, Paragraph, Row, Table, TableState},
};

use crate::board::{
    data::{Finding, WorkerRow},
    model::{
        FindingsState, Focus, MainLine, MainSort, Model, SourceFilter, StateFilter, WorkspaceFilter,
    },
    theme,
};

use super::{
    format::{FOOTER_MAIN, age_dur, age_ms, bytes, cpu_util, hhmmss, note_text},
    inspector::render_inspector,
    layout::{main_layout, status_lines},
};

struct WorkerColumn {
    title: &'static str,
    width: Constraint,
    min_inner: u16,
    min_inner_all: u16,
    all_only: bool,
    cell: fn(&WorkerRow, bool, &BTreeMap<String, String>) -> Cell<'static>,
}

/// Ordered Workers-table columns: ID/[WORKSPACE]/SOURCE/STATE/WAIT always,
/// ROLE and MODEL from inner width 56 (70 with `--all`), TURN/LAST/OUTCOME
/// from 86 (100), CPU and MEM from 105 (119).
const WORKER_COLUMNS: &[WorkerColumn] = &[
    WorkerColumn {
        title: "ID",
        width: Constraint::Min(5),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, selected, _| {
            Cell::from(format!("{}{}", if selected { ">" } else { "" }, row.id))
        },
    },
    WorkerColumn {
        title: "WORKSPACE",
        width: Constraint::Min(12),
        min_inner: 0,
        min_inner_all: 0,
        all_only: true,
        cell: |row, _, labels| {
            let label = row
                .workspace
                .as_ref()
                .and_then(|key| labels.get(key))
                .cloned()
                .unwrap_or_else(|| "-".into());
            Cell::from(label)
        },
    },
    WorkerColumn {
        title: "SOURCE",
        width: Constraint::Min(8),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, _, _| Cell::from(row.source.clone().unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "STATE",
        width: Constraint::Min(9),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, _, _| {
            let waiting = row.wait_ms.is_some();
            let state = if waiting {
                "waiting"
            } else {
                row.state.as_str()
            };
            Cell::from(state.to_owned()).style(theme::worker_state(waiting, row.state.as_str()))
        },
    },
    WorkerColumn {
        title: "WAIT",
        width: Constraint::Min(7),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, _, _| Cell::from(row.wait_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "ROLE",
        width: Constraint::Min(10),
        min_inner: 56,
        min_inner_all: 70,
        all_only: false,
        cell: |row, _, _| {
            let role = row
                .agent
                .clone()
                .or_else(|| row.role.clone())
                .unwrap_or_else(|| "-".into());
            Cell::from(role)
        },
    },
    WorkerColumn {
        title: "MODEL",
        width: Constraint::Min(12),
        min_inner: 56,
        min_inner_all: 70,
        all_only: false,
        cell: |row, _, _| Cell::from(row.model.clone().unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "TURN",
        width: Constraint::Min(7),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _| Cell::from(row.turn_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "LAST",
        width: Constraint::Min(7),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _| Cell::from(row.activity_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "OUTCOME",
        width: Constraint::Min(12),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _| {
            Cell::from(row.outcome.clone().unwrap_or_else(|| "-".into()))
                .style(theme::outcome(row.outcome.as_deref()))
        },
    },
    WorkerColumn {
        title: "CPU",
        width: Constraint::Min(6),
        min_inner: 105,
        min_inner_all: 119,
        all_only: false,
        cell: |row, _, _| Cell::from(row.cpu_util.map(cpu_util).unwrap_or_else(|| "n/a".into())),
    },
    WorkerColumn {
        title: "MEM",
        width: Constraint::Min(9),
        min_inner: 105,
        min_inner_all: 119,
        all_only: false,
        cell: |row, _, _| Cell::from(row.memory.map(bytes).unwrap_or_else(|| "n/a".into())),
    },
];

fn visible_columns(pane_width: u16, all: bool) -> Vec<&'static WorkerColumn> {
    let inner = pane_width.saturating_sub(2);
    WORKER_COLUMNS
        .iter()
        .filter(|col| {
            (!col.all_only || all)
                && inner
                    >= if all {
                        col.min_inner_all
                    } else {
                        col.min_inner
                    }
        })
        .collect()
}

pub(super) fn render_main(model: &Model, frame: &mut Frame, area: Rect) {
    let Some(layout) = main_layout(model, area) else {
        return;
    };
    let labels = model.workspace_labels();
    let mut header: Vec<Line> = vec![
        header_line(model),
        Line::from(counts_line(model)),
        Line::from(traffic_line(model, area.width)),
    ];
    header.extend(status_lines(model).into_iter().map(Line::from));
    for (index, line) in header.into_iter().enumerate() {
        frame.render_widget(
            Paragraph::new(line),
            Rect::new(area.x, area.y + index as u16, area.width, 1),
        );
    }
    if layout.overlay {
        if let Some(area) = layout.inspector {
            render_inspector(model, frame, area, &labels);
        }
    } else {
        if let Some(workers) = layout.workers {
            render_workers(model, frame, workers, &labels);
        }
        if let Some(findings) = layout.findings {
            render_findings(model, frame, findings, &labels, layout.findings_compact);
        }
        if let Some(area) = layout.inspector {
            render_inspector(model, frame, area, &labels);
        }
    }
    frame.render_widget(Paragraph::new(main_footer(model)), layout.footer);
}

fn header_line(model: &Model) -> Line<'static> {
    let scope = if model.all {
        format!("all workspaces ({})", model.live.known_workspaces.len())
    } else {
        model
            .live
            .scope_label
            .clone()
            .unwrap_or_else(|| "-".to_owned())
    };
    let state_span = if model.connection.connected {
        Span::from("  connected")
    } else if model.connection.next_connect.is_some() {
        Span::styled("  disconnected", theme::connection_alert())
    } else {
        Span::styled("  connecting", theme::connection_alert())
    };
    let mut spans = vec![
        Span::from("acporter board"),
        Span::from(format!("  {scope}")),
        state_span,
        Span::from(format!(
            "  sample {}",
            model
                .live
                .sample_age_ms
                .map(age_ms)
                .unwrap_or_else(|| "none".into())
        )),
    ];
    if let Some(stale) = model.connection.stale_for {
        spans.push(Span::from(format!("  stale {}", age_dur(stale))));
    }
    Line::from(spans)
}

fn counts_line(model: &Model) -> String {
    let waiting = model
        .live
        .rows
        .iter()
        .filter(|row| row.wait_ms.is_some())
        .count();
    let busy = model
        .live
        .rows
        .iter()
        .filter(|row| row.wait_ms.is_none() && row.state == "busy")
        .count();
    let idle = model
        .live
        .rows
        .iter()
        .filter(|row| row.state == "idle")
        .count();
    let starting = model
        .live
        .rows
        .iter()
        .filter(|row| row.state == "starting")
        .count();
    let mut parts = vec![format!("workers {}", model.live.rows.len())];
    for (name, count) in [
        ("waiting", waiting),
        ("busy", busy),
        ("idle", idle),
        ("starting", starting),
    ] {
        if count > 0 {
            parts.push(format!("{name} {count}"));
        }
    }
    parts.push(format!(
        "turns {}",
        model
            .live
            .turns_completed
            .map(|turns| turns.to_string())
            .unwrap_or_else(|| "-".into())
    ));
    parts.push(format!(
        "turns/min {}",
        model
            .live
            .rate
            .map(|rate| rate.to_string())
            .unwrap_or_else(|| "--".into())
    ));
    parts.push(format!(
        "slots {}/{}",
        model.live.slots.0.unwrap_or(0),
        model.live.slots.1.unwrap_or(0)
    ));
    parts.join("  ")
}

fn traffic_line(model: &Model, width: u16) -> String {
    if width > 80 {
        format!(
            "IPC in {}/{}f  out {}/{}f    ACP in {}/{}f  out {}/{}f",
            bytes(model.live.traffic[0]),
            model.live.traffic[1],
            bytes(model.live.traffic[2]),
            model.live.traffic[3],
            bytes(model.live.traffic[4]),
            model.live.traffic[5],
            bytes(model.live.traffic[6]),
            model.live.traffic[7],
        )
    } else {
        format!(
            "IPC in {}  out {}    ACP in {}  out {}",
            bytes(model.live.traffic[0]),
            bytes(model.live.traffic[2]),
            bytes(model.live.traffic[4]),
            bytes(model.live.traffic[6]),
        )
    }
}

fn render_workers(model: &Model, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
    let columns = visible_columns(area.width, model.all);
    let titles: Vec<Cell> = columns.iter().map(|col| Cell::from(col.title)).collect();
    let widths: Vec<Constraint> = columns.iter().map(|col| col.width).collect();
    let groups = model.filtered_groups();
    let mut rows = Vec::new();
    let mut headers: Vec<(usize, String)> = Vec::new();
    let mut cursor_on_worker = false;
    let mut any_worker = false;
    for (position, line) in model.visible_lines().iter().enumerate() {
        match line {
            MainLine::Header(name) => {
                let count = groups.get(name).map_or(0, Vec::len);
                let marker = if model.main.folded.contains(name) {
                    '\u{25B8}'
                } else {
                    '\u{25BE}'
                };
                let cursor = if position == model.main.worker_cursor {
                    "> "
                } else {
                    ""
                };
                headers.push((position, format!("{cursor}{marker} {name} ({count})")));
                rows.push(Row::new(Vec::<Cell>::new()));
            }
            MainLine::Worker(index) => {
                let row = &model.live.rows[*index];
                let selected = position == model.main.worker_cursor;
                if selected {
                    cursor_on_worker = true;
                }
                any_worker = true;
                rows.push(Row::new(
                    columns.iter().map(|col| (col.cell)(row, selected, labels)),
                ));
            }
        }
    }
    let mut title = "Workers".to_owned();
    if let Some(stale) = model.connection.stale_for {
        title = format!("Workers (stale {})", age_dur(stale));
    }
    let selected = cursor_on_worker.then_some(model.main.worker_cursor);
    let highlight = theme::selected_row(model.main.focus == Focus::Workers);
    let table = Table::new(rows, widths)
        .header(Row::new(titles))
        .column_spacing(2)
        .row_highlight_style(highlight)
        .block(Block::bordered().title(title));
    let mut state = TableState::default().with_selected(selected);
    frame.render_stateful_widget(table, area, &mut state);
    // Controller headers are not table cells because their text must
    // span the full width; the blank rows reserve the vertical space
    // and the text is drawn over them after the table renders.
    let offset = state.offset();
    let left = area.x + 1;
    let width = area.width.saturating_sub(2);
    let last_row = area.bottom().saturating_sub(2);
    let filtered_empty = !any_worker && headers.is_empty() && !model.live.rows.is_empty();
    for (position, text) in headers {
        if position < offset || width == 0 {
            continue;
        }
        let y = area.y + 2 + (position - offset) as u16;
        if y <= last_row {
            frame.render_widget(
                Paragraph::new(text).style(theme::group_header()),
                Rect::new(left, y, width, 1),
            );
        }
    }
    if filtered_empty && width > 0 && offset == 0 && area.y + 2 <= last_row {
        frame.render_widget(
            Paragraph::new("no workers match the filters"),
            Rect::new(left, area.y + 2, width, 1),
        );
    }
}

fn render_findings(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    labels: &BTreeMap<String, String>,
    compact: bool,
) {
    if model.live.main_findings.is_empty() {
        let line = match model.live.main_findings_state {
            FindingsState::Loading => "findings loading".to_owned(),
            FindingsState::Ready => "no findings in the last 60 min".to_owned(),
            FindingsState::Failed => match &model.live.main_findings_error {
                Some(error) => format!("findings unavailable: {error}"),
                None => "findings unavailable".to_owned(),
            },
        };
        frame.render_widget(Paragraph::new(line), area);
        return;
    }
    if compact {
        let index = model
            .main
            .finding_cursor
            .min(model.live.main_findings.len() - 1);
        let mut line = finding_line(model, &model.live.main_findings[index], index, labels);
        if model.live.main_findings_stale {
            line.spans.insert(0, Span::from("[stale] "));
        }
        frame.render_widget(Paragraph::new(line), area);
        return;
    }
    let mut lines: Vec<Line> = Vec::new();
    if let Some(error) = &model.live.main_findings_error {
        lines.push(Line::from(error.clone()));
    }
    for (index, finding) in model.live.main_findings.iter().enumerate() {
        lines.push(finding_line(model, finding, index, labels));
    }
    let mut title = "Findings  last 60 min".to_owned();
    if model.live.main_findings_stale {
        title.push_str("  stale");
    }
    let list = List::new(lines).block(Block::bordered().title(title));
    let mut state = ListState::default().with_selected(Some(model.main.finding_cursor));
    frame.render_stateful_widget(list, area, &mut state);
}

fn finding_line(
    model: &Model,
    finding: &Finding,
    index: usize,
    labels: &BTreeMap<String, String>,
) -> Line<'static> {
    let selected = index == model.main.finding_cursor;
    let mut text = format!(
        "{}{}  {}  {}  {}  {}",
        if selected { ">" } else { "" },
        hhmmss(finding.at),
        finding.severity,
        finding.detector,
        finding.rule,
        finding.source.clone().unwrap_or_else(|| "-".into()),
    );
    if model.all
        && let Some(label) = finding.workspace.as_ref().and_then(|key| labels.get(key))
    {
        text.push_str(&format!("  {label}"));
    }
    let style = theme::finding_severity(
        finding.severity.as_str(),
        selected && model.main.focus == Focus::Findings,
    );
    Line::styled(text, style)
}

/// The Main footer: the editor, the kill confirmation, then notes,
/// active filters, sort mode, and the key hint.
fn main_footer(model: &Model) -> String {
    if let (Some(text), Some(binding)) = (&model.control.input, &model.control.input_binding) {
        return format!(
            "message: {text}_  worker {}  Enter sends  Esc cancels",
            binding.worker
        );
    }
    if let Some(binding) = &model.control.confirm_kill {
        return format!(
            "Kill worker {}? y/N  y confirm  other cancels",
            binding.worker
        );
    }
    let mut parts: Vec<String> = Vec::new();
    if let Some(note) = &model.control.note {
        parts.push(note_text(note));
    }
    let mut filters = Vec::new();
    if let WorkspaceFilter::Key(key) = &model.main.filter.workspace {
        filters.push(format!("ws {key}"));
    }
    if let SourceFilter::Name(name) = &model.main.filter.source {
        filters.push(format!("src {name}"));
    }
    if model.main.filter.state != StateFilter::All {
        filters.push(format!("state {}", model.main.filter.state.label()));
    }
    if !filters.is_empty() {
        parts.push(format!("filters: {}", filters.join(" ")));
    }
    parts.push(format!(
        "sort {}",
        match model.main.sort {
            MainSort::IdAsc => "id",
            MainSort::Priority => "priority",
        }
    ));
    if !model.control.available {
        parts.push("control unavailable: upgrade the daemon".to_owned());
    }
    parts.push(FOOTER_MAIN.to_owned());
    parts.join("  ")
}
