use std::time::SystemTime;

use super::history;

pub(super) const HISTORY_LOST_RULE: &str = "history_lost";

pub(super) struct LossRange {
    pub(super) partition: history::Partition,
    pub(super) from: u64,
    pub(super) to: u64,
    pub(super) records: u64,
    pub(super) gap_written: bool,
    /// Collector report time; `None` attributes a storage write failure to
    /// the start of its lost interval.
    pub(super) reported_at: Option<SystemTime>,
}

impl LossRange {
    fn merge_report_time(
        left: Option<SystemTime>,
        right: Option<SystemTime>,
    ) -> Option<SystemTime> {
        match (left, right) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (Some(at), None) | (None, Some(at)) => Some(at),
            (None, None) => None,
        }
    }

    pub(super) fn merge(ranges: &mut Vec<Self>, incoming: Self) {
        let incoming_from = incoming.from;
        let incoming_to = incoming.to;
        let incoming_gap = incoming.gap_written;
        let mut merged = incoming;
        let mut matched: Option<(u64, u64, bool)> = None;
        let mut matched_count = 0usize;
        ranges.retain(|range| {
            if range.partition != merged.partition
                || merged.to < range.from
                || merged.from > range.to
            {
                return true;
            }
            matched_count += 1;
            matched = Some((range.from, range.to, range.gap_written));
            merged.from = merged.from.min(range.from);
            merged.to = merged.to.max(range.to);
            merged.records += range.records;
            merged.reported_at = Self::merge_report_time(merged.reported_at, range.reported_at);
            false
        });
        merged.gap_written = match (matched_count, matched) {
            (0, _) => incoming_gap,
            (1, Some((from, to, gap_written))) => {
                merged.from == from
                    && merged.to == to
                    && (gap_written
                        || (incoming_from == merged.from
                            && incoming_to == merged.to
                            && incoming_gap))
            }
            _ => false,
        };
        ranges.push(merged);
    }

    pub(super) fn bound(ranges: &mut Vec<Self>, partition: &history::Partition) {
        let count = ranges
            .iter()
            .filter(|range| &range.partition == partition)
            .count();
        if count <= super::LOSS_RANGE_CAP {
            return;
        }
        let mut merged: Option<Self> = None;
        ranges.retain_mut(|range| {
            if &range.partition != partition {
                return true;
            }
            match &mut merged {
                Some(merged) => {
                    merged.from = merged.from.min(range.from);
                    merged.to = merged.to.max(range.to);
                    merged.records += range.records;
                    merged.gap_written = false;
                    merged.reported_at =
                        Self::merge_report_time(merged.reported_at, range.reported_at);
                    false
                }
                slot @ None => {
                    *slot = Some(Self {
                        partition: range.partition.clone(),
                        from: range.from,
                        to: range.to,
                        records: range.records,
                        gap_written: false,
                        reported_at: range.reported_at,
                    });
                    false
                }
            }
        });
        if let Some(merged) = merged {
            ranges.push(merged);
        }
    }
}
