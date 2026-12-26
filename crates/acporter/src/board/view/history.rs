use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Block, Paragraph},
};

use crate::board::{
    data::{TrendRow, TrendSeries, TrendState},
    keys::{col_width, footer_hints, pack_footer},
    model::{Model, PageKind, SourceFilter, WorkspaceFilter},
};

use super::format::{BLOCKS, TREND_LABEL_WIDTH, block_index, bytes, hhmm};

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
        let avail = usize::from(area.width.saturating_sub(2)).saturating_sub(TREND_LABEL_WIDTH);
        let series: TrendSeries = [
            ("turns", |row| row.turns),
            ("ipc in", |row| row.bytes[0]),
            ("ipc out", |row| row.bytes[1]),
            ("acp in", |row| row.bytes[2]),
            ("acp out", |row| row.bytes[3]),
        ];
        let format_stat = |idx: usize, value: Option<u64>| match value {
            None => "n/a".to_owned(),
            Some(v) if idx == 0 => format!("{v}/m"),
            Some(v) => bytes(v),
        };
        let stats_for = |rows: &[&TrendRow]| -> Vec<String> {
            series
                .iter()
                .enumerate()
                .map(|(idx, (_, get))| {
                    let peak = rows
                        .iter()
                        .filter(|row| row.state != TrendState::Gap)
                        .map(|row| get(row))
                        .max();
                    let latest = rows
                        .last()
                        .filter(|row| row.state != TrendState::Gap)
                        .map(|row| get(row));
                    format!(
                        "peak {}  last {}",
                        format_stat(idx, peak),
                        format_stat(idx, latest)
                    )
                })
                .collect()
        };
        let full_cells = avail.min(page.rows.len());
        let full_rows: Vec<&TrendRow> = page.rows.iter().take(full_cells).rev().collect();
        let probe = stats_for(&full_rows);
        let stats_w = probe.iter().map(|s| col_width(s)).max().unwrap_or(0);
        // Reserve stats only when at least 20 chart columns remain legible.
        let mut show_stats = avail >= stats_w + 2 + 20;
        let chart_w = if show_stats {
            avail.saturating_sub(stats_w + 2)
        } else {
            avail
        };
        let cells = chart_w.min(page.rows.len());
        let mut rows: Vec<&TrendRow> = page.rows.iter().take(cells).rev().collect();
        let mut stats = if show_stats {
            stats_for(&rows)
        } else {
            Vec::new()
        };
        if show_stats {
            let actual_stats_w = stats.iter().map(|s| col_width(s)).max().unwrap_or(0);
            if actual_stats_w > stats_w {
                show_stats = avail >= actual_stats_w + 2 + 20;
                let chart_w = if show_stats {
                    avail.saturating_sub(actual_stats_w + 2)
                } else {
                    avail
                };
                let cells = chart_w.min(page.rows.len());
                rows = page.rows.iter().take(cells).rev().collect();
                stats = if show_stats {
                    stats_for(&rows)
                } else {
                    Vec::new()
                };
            }
        }
        let gaps = rows
            .iter()
            .filter(|row| row.state == TrendState::Gap)
            .count();
        let max_turns = rows
            .iter()
            .filter(|row| row.state != TrendState::Gap)
            .map(|row| row.turns)
            .max();
        let max_bytes = rows
            .iter()
            .filter(|row| row.state != TrendState::Gap)
            .flat_map(|row| row.bytes.iter().copied())
            .max();
        for (idx, (name, get)) in series.iter().enumerate() {
            let max = rows
                .iter()
                .filter(|row| row.state != TrendState::Gap)
                .map(|row| get(row))
                .max()
                .unwrap_or(0)
                .max(1);
            let mut line = format!("{name:<8}");
            for row in &rows {
                let value = get(row);
                line.push(match row.state {
                    TrendState::Gap => '░',
                    TrendState::Zero => '·',
                    TrendState::Data if value == 0 => '·',
                    TrendState::Data => BLOCKS[block_index(value, max)],
                });
            }
            if show_stats {
                line.push_str("  ");
                line.push_str(&stats[idx]);
            }
            lines.push(Line::from(line));
        }
        lines.push(Line::from(format!(
            "zero ·   unavailable ░ ({gaps} min)   max turns {}   max bytes {}",
            max_turns.map_or_else(|| "n/a".to_owned(), |v| v.to_string()),
            max_bytes.map_or_else(|| "n/a".to_owned(), bytes),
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
    let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
    let hints = footer_hints(model);
    let footer = pack_footer(
        usize::from(chunks[1].width),
        &[],
        &[],
        &hints,
        Some("? help"),
    );
    let paragraph = Paragraph::new(lines).block(
        Block::bordered()
            .title(title)
            .title_style(model.theme.pane_title(true))
            .border_style(model.theme.pane_border(true)),
    );
    frame.render_widget(paragraph, chunks[0]);
    frame.render_widget(Paragraph::new(footer), chunks[1]);
}
