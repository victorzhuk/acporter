use std::time::Duration;

use ratatui::text::Line;

use super::super::data::WorkerRow;

pub(in crate::board) const TREND_LABEL_WIDTH: usize = 8;
pub(in crate::board) const BLOCKS: [char; 9] = [' ', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

pub(in crate::board) fn worker_state(row: &WorkerRow) -> String {
    if row.wait_ms.is_some() {
        "waiting".to_owned()
    } else {
        row.state.clone()
    }
}

pub(in crate::board) fn age_ms(millis: u64) -> String {
    age(millis)
}

pub(in crate::board) fn age_dur(value: Duration) -> String {
    age(u64::try_from(value.as_millis()).unwrap_or(u64::MAX))
}

fn age(millis: u64) -> String {
    if millis < 1000 {
        format!("{millis}ms")
    } else if millis < 60_000 {
        format!("{}s", millis / 1000)
    } else if millis < 3_600_000 {
        format!("{}m{}s", millis / 60_000, millis / 1000 % 60)
    } else {
        format!("{}h{}m", millis / 3_600_000, millis / 60_000 % 60)
    }
}

pub(in crate::board) fn bytes(value: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    if value < KIB {
        format!("{value}B")
    } else if value < MIB {
        format!("{:.1}KiB", value as f64 / KIB as f64)
    } else if value < GIB {
        format!("{:.1}MiB", value as f64 / MIB as f64)
    } else {
        format!("{:.1}GiB", value as f64 / GIB as f64)
    }
}

pub(in crate::board) fn cpu_util(value: f64) -> String {
    format!("{:.1}%", value * 100.0)
}

pub(in crate::board) fn hhmm(minute: u64) -> String {
    format!("{:02}:{:02}", minute / 60 % 24, minute % 60)
}

pub(in crate::board) fn hhmmss(at: u64) -> String {
    let seconds = at % 86_400;
    format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    )
}

pub(in crate::board) fn short_key(key: &str) -> String {
    key.chars().take(8).collect()
}

pub(in crate::board) fn block_index(value: u64, max: u64) -> usize {
    let scaled = (u128::from(value) * 8).div_ceil(u128::from(max));
    usize::try_from(scaled.clamp(1, 8)).unwrap_or(8)
}

pub(in crate::board) fn field(name: &str, value: Option<String>) -> Line<'static> {
    Line::from(format!("{name} {}", value.unwrap_or_else(|| "-".into())))
}

pub(in crate::board) fn resource_field(name: &str, value: Option<String>) -> Line<'static> {
    Line::from(format!("{name} {}", value.unwrap_or_else(|| "n/a".into())))
}

pub(in crate::board) fn read_only_text(value: Option<bool>) -> String {
    match value {
        Some(true) => "yes".to_owned(),
        Some(false) => "no".to_owned(),
        None => "n/a".to_owned(),
    }
}

pub(in crate::board) fn last_turn_text(value: Option<Option<u64>>) -> String {
    match value {
        Some(Some(ms)) => age_ms(ms),
        Some(None) => "no turn yet".to_owned(),
        None => "n/a".to_owned(),
    }
}

/// The footer form of a control note: the bound worker leads, so the
/// target of a busy note, a decline, or an outcome stays visible in the
/// one-line footer with or without the inspector pane.
pub(in crate::board) fn note_text(note: &(u64, String)) -> String {
    format!("w{} {}", note.0, note.1)
}

pub(in crate::board) fn peer_activity_age(
    last_activity_ms: Option<u64>,
    now_unix_ms: u64,
) -> String {
    let Some(ts) = last_activity_ms else {
        return "-".to_owned();
    };
    let age = now_unix_ms.saturating_sub(ts);
    if age >= 86_400_000 {
        format!("{}d{}h", age / 86_400_000, age / 3_600_000 % 24)
    } else {
        age_ms(age)
    }
}

pub(in crate::board) fn fit_peer_label(
    base: &str,
    suffix: Option<&str>,
    max_width: usize,
) -> String {
    use crate::board::keys::{col_width, truncate_ellipsis};
    if max_width == 0 {
        return String::new();
    }
    let Some(suffix) = suffix else {
        return truncate_ellipsis(base, max_width);
    };
    let suffix_w = col_width(suffix);
    if suffix_w >= max_width {
        return truncate_ellipsis(suffix, max_width);
    }
    let base_budget = max_width - suffix_w;
    format!("{}{}", truncate_ellipsis(base, base_budget), suffix)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hhmmss_uses_the_day_remainder_without_slicing() {
        assert_eq!(hhmmss(0), "00:00:00");
        assert_eq!(hhmmss(3_723), "01:02:03");
        assert_eq!(hhmmss(86_400 + 3_723), "01:02:03");
        assert_eq!(hhmmss(u64::MAX), "07:00:15");
    }
}
