use std::collections::BTreeMap;

use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Style,
    text::{Line, Span},
    widgets::{
        Block, Cell, List, ListState, Paragraph, Row, Scrollbar, ScrollbarOrientation,
        ScrollbarState, Table, TableState,
    },
};

use crate::board::{
    data::{Finding, WorkerRow},
    editor::TextEditor,
    keys::{col_width, footer_hints, pack_footer},
    model::{
        FindingsState, Focus, MainLine, MainSort, Model, SourceFilter, StateFilter, WorkspaceFilter,
    },
    theme::Theme,
};

use super::{
    format::{age_dur, age_ms, bytes, cpu_util, hhmmss, note_text},
    inspector::render_inspector,
    layout::{main_layout, min_width, status_lines},
};

struct WorkerColumn {
    title: &'static str,
    width: Constraint,
    min_inner: u16,
    min_inner_all: u16,
    all_only: bool,
    cell: fn(&WorkerRow, bool, &BTreeMap<String, String>, Theme) -> Cell<'static>,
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
        cell: |row, selected, _, _| {
            Cell::from(format!("{}{}", if selected { ">" } else { "" }, row.id))
        },
    },
    WorkerColumn {
        title: "WORKSPACE",
        width: Constraint::Min(12),
        min_inner: 0,
        min_inner_all: 0,
        all_only: true,
        cell: |row, _, labels, _| {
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
        cell: |row, _, _, _| Cell::from(row.source.clone().unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "STATE",
        width: Constraint::Min(9),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, _, _, theme| {
            let waiting = row.wait_ms.is_some();
            let state = if waiting {
                "waiting"
            } else {
                row.state.as_str()
            };
            Cell::from(state.to_owned()).style(theme.worker_state(waiting, row.state.as_str()))
        },
    },
    WorkerColumn {
        title: "WAIT",
        width: Constraint::Min(7),
        min_inner: 0,
        min_inner_all: 0,
        all_only: false,
        cell: |row, _, _, _| Cell::from(row.wait_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "ROLE",
        width: Constraint::Min(10),
        min_inner: 56,
        min_inner_all: 70,
        all_only: false,
        cell: |row, _, _, _| {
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
        cell: |row, _, _, _| Cell::from(row.model.clone().unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "TURN",
        width: Constraint::Min(7),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _, _| Cell::from(row.turn_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "LAST",
        width: Constraint::Min(7),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _, _| Cell::from(row.activity_ms.map(age_ms).unwrap_or_else(|| "-".into())),
    },
    WorkerColumn {
        title: "OUTCOME",
        width: Constraint::Min(12),
        min_inner: 86,
        min_inner_all: 100,
        all_only: false,
        cell: |row, _, _, theme| {
            Cell::from(row.outcome.clone().unwrap_or_else(|| "-".into()))
                .style(theme.outcome(row.outcome.as_deref()))
        },
    },
    WorkerColumn {
        title: "CPU",
        width: Constraint::Min(6),
        min_inner: 105,
        min_inner_all: 119,
        all_only: false,
        cell: |row, _, _, _| Cell::from(row.cpu_util.map(cpu_util).unwrap_or_else(|| "n/a".into())),
    },
    WorkerColumn {
        title: "MEM",
        width: Constraint::Min(9),
        min_inner: 105,
        min_inner_all: 119,
        all_only: false,
        cell: |row, _, _, _| Cell::from(row.memory.map(bytes).unwrap_or_else(|| "n/a".into())),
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
    let multi = model.controller_names().len() > 1;
    let groups = model.filtered_groups_with(&labels, multi);
    let matched: usize = groups.values().map(Vec::len).sum();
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
            render_inspector(model, frame, area, &labels, true);
        }
    } else {
        if let Some(workers) = layout.workers {
            render_workers(model, frame, workers, &labels, &groups, matched);
        }
        if let Some(findings) = layout.findings {
            render_findings(model, frame, findings, &labels, layout.findings_compact);
        }
        if let Some(area) = layout.inspector {
            render_inspector(model, frame, area, &labels, false);
        }
    }
    render_footer(model, frame, layout.footer, matched);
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
        Span::styled("  disconnected", model.theme.connection_alert())
    } else {
        Span::styled("  connecting", model.theme.connection_alert())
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
        spans.push(Span::styled(
            format!("  stale {}", age_dur(stale)),
            model.theme.stale(),
        ));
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
        .filter(|row| row.wait_ms.is_none() && row.state == "idle")
        .count();
    let starting = model
        .live
        .rows
        .iter()
        .filter(|row| row.wait_ms.is_none() && row.state == "starting")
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

fn render_workers(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    labels: &BTreeMap<String, String>,
    groups: &BTreeMap<String, Vec<usize>>,
    matched: usize,
) {
    let visible = Model::lines_from_groups(groups, &model.main.folded);
    let inner = Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    let viewport = usize::from(inner.height.saturating_sub(1));
    let overflow = viewport > 0 && visible.len() > viewport;
    let min_w = min_width(model.all);
    let show_bar = overflow && area.width > min_w && inner.width > 1;
    let table_area = if show_bar {
        Rect {
            width: inner.width - 1,
            ..inner
        }
    } else {
        inner
    };
    let columns = visible_columns(table_area.width + 2, model.all);
    let titles: Vec<Cell> = columns.iter().map(|col| Cell::from(col.title)).collect();
    let widths: Vec<Constraint> = columns.iter().map(|col| col.width).collect();
    let mut rows = Vec::new();
    let mut headers: Vec<(usize, String)> = Vec::new();
    let mut cursor_on_worker = false;
    let mut any_worker = false;
    let mut visible_waiting = 0usize;
    for (position, line) in visible.iter().enumerate() {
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
                if row.wait_ms.is_some() {
                    visible_waiting += 1;
                }
                any_worker = true;
                rows.push(Row::new(
                    columns
                        .iter()
                        .map(|col| (col.cell)(row, selected, labels, model.theme)),
                ));
            }
        }
    }
    let mut title = "Workers".to_owned();
    if let Some(stale) = model.connection.stale_for {
        title = format!("Workers (stale {})", age_dur(stale));
    }
    if model.main.filter.has_active() {
        title.push_str(&format!(" ({matched}/{})", model.live.rows.len()));
    }
    if visible_waiting > 0 {
        title.push_str(&format!("  waiting {visible_waiting}"));
    }
    if overflow {
        title.push_str(&format!(
            "  {}/{}",
            model.main.worker_cursor + 1,
            visible.len()
        ));
    }
    let focused = model.main.focus == Focus::Workers;
    let block = Block::bordered()
        .title(title)
        .title_style(model.theme.pane_title(focused))
        .border_style(model.theme.pane_border(focused));
    frame.render_widget(block, area);
    let selected = cursor_on_worker.then_some(model.main.worker_cursor);
    let cursor = model
        .main
        .worker_cursor
        .min(visible.len().saturating_sub(1));
    let offset = if viewport == 0 {
        0
    } else {
        cursor
            .saturating_sub(viewport - 1)
            .min(visible.len().saturating_sub(viewport))
    };
    let highlight = model.theme.selected_row(focused);
    let table = Table::new(rows, widths)
        .header(Row::new(titles))
        .column_spacing(2)
        .row_highlight_style(highlight);
    let mut state = TableState::default()
        .with_offset(offset)
        .with_selected(selected);
    frame.render_stateful_widget(table, table_area, &mut state);
    let offset = state.offset();
    if show_bar {
        let bar_area = Rect {
            x: inner.right() - 1,
            y: table_area.y + 1,
            width: 1,
            height: table_area.height.saturating_sub(1),
        };
        let mut bar_state = ScrollbarState::new(visible.len())
            .position(offset)
            .viewport_content_length(viewport);
        let scrollbar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
            .thumb_style(model.theme.scrollbar_thumb())
            .track_style(model.theme.scrollbar_track());
        frame.render_stateful_widget(scrollbar, bar_area, &mut bar_state);
    }
    // Controller headers are not table cells because their text must
    // span the full width; the blank rows reserve the vertical space
    // and the text is drawn over them after the table renders.
    let left = table_area.x;
    let width = table_area.width;
    let last_row = table_area.bottom().saturating_sub(1);
    let filtered_empty = !any_worker && headers.is_empty() && !model.live.rows.is_empty();
    for (position, text) in headers {
        if position < offset || width == 0 {
            continue;
        }
        let y = table_area.y + 1 + (position - offset) as u16;
        if y <= last_row {
            frame.render_widget(
                Paragraph::new(text).style(model.theme.group_header()),
                Rect::new(left, y, width, 1),
            );
        }
    }
    if filtered_empty && width > 0 && offset == 0 && table_area.y < last_row {
        frame.render_widget(
            Paragraph::new("no workers match the filters"),
            Rect::new(left, table_area.y + 1, width, 1),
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
        if model.live.main_findings.len() > 1 {
            line.spans.insert(
                0,
                Span::from(format!(
                    "[{}/{}] ",
                    index + 1,
                    model.live.main_findings.len()
                )),
            );
        }
        if model.live.main_findings_stale {
            line.spans
                .insert(0, Span::styled("[stale] ", model.theme.stale()));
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
    let inner = Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    let viewport = usize::from(inner.height);
    let total = lines.len();
    let overflow = viewport > 0 && total > viewport;
    let show_bar = overflow && area.width > min_width(model.all) && inner.width > 1;
    let list_area = if show_bar {
        Rect {
            width: inner.width - 1,
            ..inner
        }
    } else {
        inner
    };
    let mut title = "Findings  last 60 min".to_owned();
    if model.live.main_findings_stale {
        title.push_str("  stale");
    }
    if overflow {
        title.push_str(&format!(
            "  {}/{}",
            model.main.finding_cursor + 1,
            model.live.main_findings.len()
        ));
    }
    let focused = model.main.focus == Focus::Findings;
    let block = Block::bordered()
        .title(title)
        .title_style(model.theme.pane_title(focused))
        .border_style(model.theme.pane_border(focused));
    frame.render_widget(block, area);
    let list = List::new(lines);
    let error_offset = usize::from(model.live.main_findings_error.is_some());
    let mut state =
        ListState::default().with_selected(Some(model.main.finding_cursor + error_offset));
    frame.render_stateful_widget(list, list_area, &mut state);
    if show_bar {
        let bar_area = Rect {
            x: inner.right() - 1,
            width: 1,
            ..inner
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
    let style = model.theme.finding_severity(
        finding.severity.as_str(),
        selected && model.main.focus == Focus::Findings,
    );
    Line::styled(text, style)
}

fn render_footer(model: &Model, frame: &mut Frame, area: Rect, matched: usize) {
    if let (Some(editor), Some(binding)) = (&model.control.input, &model.control.input_binding) {
        render_message_editor(model, frame, area, editor, binding.worker);
        return;
    }
    if let Some(session) = &model.main.filter_session {
        render_filter_editor(model, frame, area, &session.editor, matched);
        return;
    }
    if let Some(binding) = &model.control.confirm_kill {
        let hints = footer_hints(model);
        let prompt = vec![format!("Kill worker {}? y/N", binding.worker)];
        let text = pack_footer(usize::from(area.width), &prompt, &[], &hints, None);
        frame.render_widget(Paragraph::new(text), area);
        return;
    }
    let mut priority: Vec<String> = Vec::new();
    if let Some(note) = &model.control.note {
        priority.push(note_text(note));
    }
    if let Some(feedback) = &model.main.feedback {
        priority.push(feedback.clone());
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
    if !model.main.filter.text.is_empty() {
        filters.push(format!("/{}", model.main.filter.text));
    }
    if !filters.is_empty() {
        priority.push(format!("filters: {}", filters.join(" ")));
    }
    let mut secondary: Vec<String> = vec![format!(
        "sort {}",
        match model.main.sort {
            MainSort::IdAsc => "id",
            MainSort::Priority => "priority",
        }
    )];
    if !model.control.available {
        secondary.push("control unavailable: upgrade the daemon".to_owned());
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

pub(super) fn render_editor_line(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    prefix: &str,
    suffix: &str,
    short_suffix: &str,
    editor: &TextEditor,
) {
    let total_w = usize::from(area.width);
    let prefix_w = col_width(prefix);
    let (shown_suffix, shown_suffix_w) = if prefix_w + 1 + col_width(suffix) <= total_w {
        (suffix, col_width(suffix))
    } else if prefix_w + 1 + col_width(short_suffix) <= total_w {
        (short_suffix, col_width(short_suffix))
    } else {
        ("", 0)
    };
    let raw_budget = total_w.saturating_sub(prefix_w + shown_suffix_w);
    let full = editor.window(usize::MAX);
    let full_text_w = (col_width(&full.before)
        + full.at_cursor.as_deref().map_or(1, col_width)
        + col_width(&full.after))
    .max(1);
    let hints = footer_hints(model);
    let mut hint_parts = Vec::new();
    let mut hint_w = 0usize;
    for hint in hints {
        let need = 2 + col_width(hint);
        if raw_budget >= full_text_w + hint_w + need {
            hint_parts.push(hint);
            hint_w += need;
        }
    }
    let text_budget = raw_budget.saturating_sub(hint_w).max(1);
    let win = editor.window(text_budget);
    let mut spans = vec![Span::from(prefix.to_owned()), Span::from(win.before)];
    match win.at_cursor {
        Some(ch) => spans.push(Span::styled(ch, Style::default().reversed())),
        None => spans.push(Span::from("_")),
    }
    if !win.after.is_empty() {
        spans.push(Span::from(win.after));
    }
    if !shown_suffix.is_empty() {
        spans.push(Span::from(shown_suffix.to_owned()));
    }
    for hint in hint_parts {
        spans.push(Span::from(format!("  {hint}")));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
    let cursor_x = area
        .x
        .saturating_add(u16::try_from(prefix_w + win.cursor_col).unwrap_or(0));
    if cursor_x < area.right() {
        frame.set_cursor_position((cursor_x, area.y));
    }
}

fn render_message_editor(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    editor: &TextEditor,
    worker: u64,
) {
    let suffix = format!(
        "  worker {}  {}L {}B",
        worker,
        editor.line_count(),
        editor.byte_len()
    );
    let short_suffix = format!("  worker {worker}");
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

fn render_filter_editor(
    model: &Model,
    frame: &mut Frame,
    area: Rect,
    editor: &TextEditor,
    matched: usize,
) {
    let suffix = format!("  {matched}/{}", model.live.rows.len());
    render_editor_line(model, frame, area, "filter: ", &suffix, &suffix, editor);
}
