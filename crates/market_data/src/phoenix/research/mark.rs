//! One market's mark price as known at a receive time, from the recorder's
//! `phoenix/mark/` stream.
//!
//! A mark row is written each time the mark, its slot or the oracle
//! changes, so between rows the mark is the last row's. The reader answers
//! from the last row received at or before the time asked, never a later
//! one: fresh when it is at most `max_age_ns` old, stale when older, and
//! missing before the first row, inside a hole between segments (a
//! restart, where an older row is not carried across) and after the last
//! segment.

use super::funding::{ReadOptions, names_of};
use crate::phoenix::archive::{Archive, MarkRecord, Stream, mark_row};
use anyhow::{Result, bail};
use std::path::Path;

/// The default freshness limit: the recorder's own limit for a settlement
/// mark, 5 s.
pub const MARK_MAX_AGE_NS: i64 = 5_000_000_000;

/// The mark at a receive time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkObservation {
    Fresh {
        /// The exact text Phoenix sent.
        text: String,
        ticks: Option<i64>,
        mark_price_slot: Option<i64>,
        venue_ns: i64,
        received_ns: i64,
        age_ns: i64,
    },
    /// The last row in the same recorded span is older than the limit.
    Stale { last_received_ns: i64, age_ns: i64 },
    /// No row at or before the time in the recorded span holding it, or the
    /// time lies outside every recorded span.
    Missing,
}

/// One market's mark rows, in receive order, and the spans its segments
/// cover.
#[derive(Clone, Debug)]
pub struct MarkReader {
    instrument: String,
    rows: Vec<MarkRecord>,
    /// Receive spans `[start, stop]` of segments that follow on with no
    /// hole, in order.
    spans: Vec<(i64, i64)>,
}

impl MarkReader {
    /// One market's mark segments of the live archive under `root`.
    /// Refuses a segment that is not the live mark stream of this
    /// instrument, a row of another symbol than its segment's definition
    /// spells (exactly: `kBONK`, not `KBONK`), and rows out of receive
    /// order, naming the file and the row.
    pub fn open(root: &Path, market: &str, options: ReadOptions) -> Result<Self> {
        let (instrument, folder, _) = names_of(market);
        let archive = Archive::open(root)?;
        let segments = archive.live_segments(Stream::Mark, &folder, options.segments)?;
        if segments.is_empty() {
            bail!(
                "{}: no mark segments under phoenix/mark/{folder}",
                root.display()
            );
        }
        let mut rows: Vec<MarkRecord> = Vec::new();
        let mut windows = Vec::new();
        for (segment, symbol) in segments {
            let file = segment.path.display().to_string();
            let segment_rows = segment.rows(mark_row)?;
            for (at, row) in segment_rows.iter().enumerate() {
                if row.symbol != symbol {
                    bail!("{file}: row {at} is {}'s, not {symbol}'s", row.symbol);
                }
                if let Some(before) = rows.last() {
                    if row.received_ns < before.received_ns {
                        bail!(
                            "{file}: row {at} was received at {} ns, before the row before it ({} ns): rows out of receive order",
                            row.received_ns,
                            before.received_ns
                        );
                    }
                }
                rows.push(row.clone());
            }
            // A segment still open ends at its last row.
            let stop = segment.stop_ns.unwrap_or_else(|| {
                segment_rows
                    .last()
                    .map_or(segment.start_ns, |row| row.received_ns)
            });
            windows.push((segment.start_ns, stop));
        }
        Ok(Self::from_rows(instrument, rows, windows))
    }

    /// A reader over `rows` (in receive order) recorded in segments over
    /// `windows` (`[start, stop]` receive ns, in order).
    pub fn from_rows(instrument: String, rows: Vec<MarkRecord>, windows: Vec<(i64, i64)>) -> Self {
        let mut spans: Vec<(i64, i64)> = Vec::new();
        for (start, stop) in windows {
            match spans.last_mut() {
                Some(last) if start <= last.1 => last.1 = last.1.max(stop),
                _ => spans.push((start, stop)),
            }
        }
        Self {
            instrument,
            rows,
            spans,
        }
    }

    pub fn instrument(&self) -> &str {
        &self.instrument
    }

    pub fn rows(&self) -> &[MarkRecord] {
        &self.rows
    }

    /// The receive spans the segments cover with no hole.
    pub fn spans(&self) -> &[(i64, i64)] {
        &self.spans
    }

    /// The span holding `t_ns`.
    fn span_of(&self, t_ns: i64) -> Option<(i64, i64)> {
        let at = self.spans.partition_point(|(start, _)| *start <= t_ns);
        let span = *self.spans.get(at.checked_sub(1)?)?;
        (t_ns <= span.1).then_some(span)
    }

    /// The mark known at receive time `t_ns`: from the last row received at
    /// or before it, in the span holding it.
    pub fn as_of(&self, t_ns: i64, max_age_ns: i64) -> MarkObservation {
        let Some((span_start, _)) = self.span_of(t_ns) else {
            return MarkObservation::Missing;
        };
        let at = self.rows.partition_point(|row| row.received_ns <= t_ns);
        let Some(row) = at.checked_sub(1).map(|at| &self.rows[at]) else {
            return MarkObservation::Missing;
        };
        if row.received_ns < span_start {
            return MarkObservation::Missing;
        }
        let age_ns = t_ns - row.received_ns;
        if age_ns > max_age_ns {
            return MarkObservation::Stale {
                last_received_ns: row.received_ns,
                age_ns,
            };
        }
        MarkObservation::Fresh {
            text: row.mark_price.clone(),
            ticks: row.mark_price_ticks,
            mark_price_slot: row.mark_price_slot,
            venue_ns: row.venue_ns,
            received_ns: row.received_ns,
            age_ns,
        }
    }

    /// The share of `[from_ns, to_ns)` with a fresh mark at `max_age_ns`.
    pub fn fresh_share(&self, from_ns: i64, to_ns: i64, max_age_ns: i64) -> f64 {
        if to_ns <= from_ns {
            return 0.0;
        }
        let mut covered = 0_i128;
        let mut reach = i64::MIN;
        for (at, row) in self.rows.iter().enumerate() {
            let Some((_, stop)) = self.span_of(row.received_ns) else {
                continue;
            };
            // Fresh from the row until it is too old, the next row takes
            // over, or its span ends.
            let next = self
                .rows
                .get(at + 1)
                .map_or(i64::MAX, |next| next.received_ns);
            let end = row
                .received_ns
                .saturating_add(max_age_ns)
                .saturating_add(1)
                .min(stop.saturating_add(1))
                .min(next.max(row.received_ns));
            let start = row.received_ns.max(reach).max(from_ns);
            let end = end.min(to_ns);
            if end > start {
                covered += i128::from(end - start);
            }
            reach = reach.max(end);
        }
        covered as f64 / (to_ns - from_ns) as f64
    }
}
