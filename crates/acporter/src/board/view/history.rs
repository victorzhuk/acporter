use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Block, Paragraph},
};

use crate::board::{
    data::{TrendRow, TrendSeries, TrendState},
    model::{Model, PageKind, SourceFilter, WorkspaceFilter},
};

use super::format::{BLOCKS, TREND_LABEL_WIDTH, block_index, bytes, hhmm, history_footer};

pub(super) fn render_history(model: &Model, frame: &mut Frame, area: Rect) {
    let labels = model.workspace_labels();
    let workspace = if model.all {
        match &model.history.filter.workspace {
            WorkspaceFilter::All => "all workspaces".to_owned(),
            WorkspaceFilter::Key(key) => labels.get(key).cloned().unwrap_or_else(|| key.clone()),
        }
    } else {
        model.live.scope_label.clone().unwrap_or_else(|| "-".into())
    };
    let source = match &model.history.filter.source {
        SourceFilter::All => "all sources".to_owned(),
        SourceFilter::Name(name) => name.clone(),
    };
    let mut lines: Vec<Line> = Vec::new();
    if let Some(note) = &model.history.page_note {
        lines.push(Line::from(note.clone()));
    }
    if let Some(page) = model.history.page.as_ref() {
        let inner = usize::from(area.width.saturating_sub(2)).saturating_sub(TREND_LABEL_WIDTH);
        let cells = inner.min(page.rows.len());
        let rows: Vec<&TrendRow> = page.rows.iter().take(cells).rev().collect();
        let gaps = rows
            .iter()
            .filter(|row| row.state == TrendState::Gap)
            .count();
        let max_bytes = rows
            .iter()
            .flat_map(|row| row.bytes.iter())
            .max()
            .copied()
            .unwrap_or(0)
            .max(1);
        let series: TrendSeries = [
            ("turns", |row| row.turns),
            ("ipc in", |row| row.bytes[0]),
            ("ipc out", |row| row.bytes[1]),
            ("acp in", |row| row.bytes[2]),
            ("acp out", |row| row.bytes[3]),
        ];
        for (name, get) in series {
            let max = rows.iter().map(|row| get(row)).max().unwrap_or(0).max(1);
            let mut line = format!("{name:<8}");
            for row in &rows {
                line.push(match row.state {
                    TrendState::Gap => '░',
                    TrendState::Zero => '·',
                    TrendState::Data => BLOCKS[block_index(get(row), max)],
                });
            }
            lines.push(Line::from(line));
        }
        lines.push(Line::from(format!(
            "zero ·   unavailable ░ ({gaps} min)   max turns {}   max bytes {}",
            rows.iter().map(|row| row.turns).max().unwrap_or(0),
            bytes(max_bytes),
        )));
    }
    let kind = if model.history.page_kind == PageKind::Newest {
        "newest"
    } else {
        "older"
    };
    let title = match model.history.page.as_ref() {
        Some(page) => format!(
            "History  {workspace}  {source}  {}..{} UTC  {kind}",
            hhmm(page.from),
            hhmm(page.to),
        ),
        None => format!("History  {workspace}  {source}"),
    };
    let footer = history_footer(model.all);
    let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
    let paragraph = Paragraph::new(lines).block(Block::bordered().title(title));
    frame.render_widget(paragraph, chunks[0]);
    frame.render_widget(Paragraph::new(footer), chunks[1]);
}
