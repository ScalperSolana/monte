//! What one market's funding rows, read by [`super::hours::read_hours`],
//! say about each hour, and why an hour is unknown: the one classification
//! the archive checker (`phoenix::check::funding`) and the research reader
//! (`phoenix::research`) both list hours by, so an hour has the same reading
//! and the same reason in both.

use super::hours::{Interval, Read};
use serde::Serialize;

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// The hour (Unix seconds) a Phoenix stamp or interval start belongs to.
pub fn hour_of(timestamp: i64) -> i64 {
    timestamp.div_euclid(HOUR) * HOUR
}

/// Why an hour is unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum UnknownReason {
    /// It may have settled inside a gap in the chain (a restart, a stall, an
    /// unreadable frame).
    InsideGap,
    /// It may hold a step no anchor names.
    UnnamedStep,
    /// Inside the span the market's rows cover, but no anchor named it and
    /// no gap covers it.
    NotNamed,
    /// An anchor named it, but no joined socket rows run across it (the
    /// newest hour, before its zero is proven, or rows from before
    /// `chainContinues`).
    NoJoinedRowsAcross,
    /// Outside the span the market's funding rows cover: the recording
    /// started after it or stopped before it, or its files are missing.
    NotRecorded,
}

impl UnknownReason {
    /// The reason's name in reports and CSV files, such as `inside_gap`.
    pub fn name(self) -> &'static str {
        match self {
            Self::InsideGap => "inside_gap",
            Self::UnnamedStep => "unnamed_step",
            Self::NotNamed => "not_named",
            Self::NoJoinedRowsAcross => "no_joined_rows_across",
            Self::NotRecorded => "not_recorded",
        }
    }
}

/// What the rows say about an hour.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Reading {
    Observed { steps: Vec<i64> },
    ConfirmedZero,
    Unknown { reason: UnknownReason },
    Unsupported,
}

/// Why the interval starting at `start`, read as unknown, is unknown.
pub fn unknown_reason(read: &Read, start: i64) -> UnknownReason {
    if read.gaps.iter().any(|gap| gap.intervals.contains(&start)) {
        UnknownReason::InsideGap
    } else if read.unnamed_hours.contains(&hour_of(start)) {
        UnknownReason::UnnamedStep
    } else {
        UnknownReason::NoJoinedRowsAcross
    }
}

/// What the intervals starting at `starts`, all in one hour, say about it,
/// with the rows of its steps: unsupported if any is, unknown if any is,
/// else observed with every step in order (a zero beside an observed
/// interval adds nothing), else a confirmed zero. No interval at all: no
/// anchor named the hour.
pub fn hour_reading(read: &Read, starts: &[i64]) -> (Reading, Vec<usize>) {
    let intervals: Vec<(i64, &Interval)> = starts
        .iter()
        .filter_map(|start| Some((*start, read.intervals.get(start)?)))
        .collect();
    if intervals.is_empty() {
        let reason = UnknownReason::NotNamed;
        return (Reading::Unknown { reason }, Vec::new());
    }
    if intervals
        .iter()
        .any(|(_, interval)| **interval == Interval::Unsupported)
    {
        return (Reading::Unsupported, Vec::new());
    }
    if let Some((start, _)) = intervals
        .iter()
        .find(|(_, interval)| **interval == Interval::Unknown)
    {
        let reason = unknown_reason(read, *start);
        return (Reading::Unknown { reason }, Vec::new());
    }
    let mut steps = Vec::new();
    let mut step_rows = Vec::new();
    for (start, interval) in intervals {
        if let Interval::Observed(observed) = interval {
            steps.extend(observed);
            step_rows.extend(read.observed_rows.get(&start).into_iter().flatten());
        }
    }
    if steps.is_empty() {
        (Reading::ConfirmedZero, step_rows)
    } else {
        (Reading::Observed { steps }, step_rows)
    }
}

/// Whether the hour starting at `hour` lies outside the span a market's
/// rows cover, from its first row's receive time `first_ns` (excluded) to
/// its last's `last_ns`: an hour no interval names there is unknown as
/// [`UnknownReason::NotRecorded`], and inside it as
/// [`UnknownReason::NotNamed`].
pub fn outside_rows(hour: i64, first_ns: i64, last_ns: i64) -> bool {
    hour * NS <= first_ns || hour * NS > last_ns
}

#[cfg(test)]
mod tests {
    use super::{NS, outside_rows};

    /// An hour starting at a market's first row is outside its rows (that
    /// row cannot have seen the hour settle); one starting at its last row
    /// is inside.
    #[test]
    fn the_rows_span_excludes_its_first_row_and_includes_its_last() {
        let nine = 1_797_584_400;
        assert!(outside_rows(nine, nine * NS, nine * NS + 10));
        assert!(!outside_rows(nine, nine * NS - 1, nine * NS + 10));
        assert!(!outside_rows(nine, nine * NS - 10, nine * NS));
        assert!(outside_rows(nine, nine * NS - 10, nine * NS - 1));
    }
}
