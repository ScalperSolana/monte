//! One market's funding hours as a strategy or a backtest may use them: as
//! known at a receive time, with no row received later, or with hindsight
//! for evaluation.
//!
//! The reader takes the rows of the recorder's `phoenix/funding/` stream
//! and reads them by the documented rule ([`read_hours`] and the shared
//! hour classification), on every prefix of the rows. [`FundingReader::as_of`]
//! answers from the prefix received by a time; each hour carries the
//! earliest receive time its answer has held from (`knowable_ns`) and how
//! many answers it had before (`revision`), since a later row can still
//! change an hour: a late anchor names a step, the next segment's seed
//! proves a zero, a later unnamed step or gap makes an hour unknown.
//!
//! [`read_hours`]: crate::phoenix::check::read_hours

use super::asof::{HourAnswer, State, Timeline};
use super::source::Source;
use crate::phoenix::archive::{Archive, FundingCoverage, Segments, Stream, funding_row};
use crate::phoenix::check::funding::market_dir_of;
use crate::phoenix::funding::hours::{Gap, HourRow, RowKind, read_hours};
use crate::phoenix::funding::reading::Reading;
pub use crate::phoenix::funding::reading::{UnknownReason, hour_of};
use anyhow::{Result, bail};
use std::path::Path;

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// Which segments a reader reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    /// Finalized segments only (the default), or open ones too.
    pub segments: Segments,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            segments: Segments::Finalized,
        }
    }
}

/// What a view knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knowledge {
    /// The rows received by this receive time (Unix ns).
    AsOf(i64),
    /// Every row: hindsight, for evaluation only.
    Final,
}

/// The hours a view lists, by their start (Unix seconds): from `from_s`
/// (included) to `to_s` (excluded). With a bound, every hour on the grid
/// inside the window is listed, unknown if nothing names it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Window {
    pub from_s: Option<i64>,
    pub to_s: Option<i64>,
}

impl Window {
    pub fn contains(&self, hour: i64) -> bool {
        self.from_s.is_none_or(|from| hour >= from) && self.to_s.is_none_or(|to| hour < to)
    }
}

/// An hour's status.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// Settled by its steps, each a payment.
    Observed,
    /// No step, and joined socket rows ran across the settlement.
    ConfirmedZero,
    /// No proof either way.
    Unknown(UnknownReason),
    /// An anchor gave an interval other than an hour: the hourly reading
    /// does not apply.
    Unsupported { interval_seconds: Option<i32> },
}

impl Status {
    /// `observed`, `confirmed_zero`, `unknown` or `unsupported`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Observed => "observed",
            Self::ConfirmedZero => "confirmed_zero",
            Self::Unknown(_) => "unknown",
            Self::Unsupported { .. } => "unsupported",
        }
    }

    /// Whether the hour's amount is known: observed or a confirmed zero.
    pub fn known(&self) -> bool {
        matches!(self, Self::Observed | Self::ConfirmedZero)
    }
}

/// The settlement mark a step row carries: the mark of the last stats frame
/// before the step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettlementMark {
    /// The exact text Phoenix sent.
    pub text: String,
    /// In price ticks; `None` when the text is off the tick grid.
    pub ticks: Option<i64>,
}

/// An exact rate: `numerator / denominator` per hour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rate {
    pub numerator: i128,
    pub denominator: i128,
}

/// One `CumulativeStep` an hour took.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepRef {
    /// Quote lots per base lot.
    pub step: i64,
    pub previous: i64,
    pub counter: i64,
    pub received_ns: i64,
    /// The interval start (Unix seconds) that names the step: in an hour
    /// with two starts, the one this step belongs to.
    pub interval_start_s: i64,
    pub slot: Option<i64>,
    /// The row's index among the reader's rows.
    pub row_index: usize,
    pub settlement_mark: Option<SettlementMark>,
}

/// One market-hour, as known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundingHour {
    /// Monte's instrument, such as `PHOENIX.SOLUSDCP`.
    pub instrument: String,
    /// The hour on the grid (Unix seconds).
    pub hour_s: i64,
    /// The interval start an anchor named, this market's own clock (the
    /// latest, if two fall in the hour; GOLD's moved to 23:00:07 on 21
    /// December 2026); the hour itself when no anchor named one.
    pub interval_start_s: i64,
    /// Every interval start in the hour, in order.
    pub interval_starts: Vec<i64>,
    /// `fundingIntervalSeconds` from the anchors naming it.
    pub interval_seconds: Option<i32>,
    pub status: Status,
    /// The sum of the steps if observed, 0 if a confirmed zero, else none.
    pub step_quote_lots_per_base_lot: Option<i64>,
    pub steps: Vec<StepRef>,
    /// The last step's settlement mark.
    pub settlement_mark: Option<SettlementMark>,
    /// `step / (mark ticks × tick size)` for a single-step hour with a
    /// mark on the grid.
    pub rate: Option<Rate>,
    /// The receive time of the row the answer rests on: the latest step's
    /// row if observed, the proving row if a confirmed zero.
    pub observed_ns: Option<i64>,
    /// The earliest receive time from which this answer has held. `None`
    /// before any row.
    pub knowable_ns: Option<i64>,
    /// How many earlier answers the hour had.
    pub revision: u32,
    pub source: Source,
}

/// A market's hours as known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundingView {
    pub knowledge: Knowledge,
    /// By hour.
    pub hours: Vec<FundingHour>,
}

impl FundingView {
    /// The hour starting at `hour_s`, if listed.
    pub fn hour(&self, hour_s: i64) -> Option<&FundingHour> {
        self.hours.iter().find(|hour| hour.hour_s == hour_s)
    }
}

/// Receive spans with joined socket rows, and the gaps between them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coverage {
    /// (first, last) receive times of each run of joined socket rows.
    pub runs: Vec<(i64, i64)>,
    /// Each gap's counter change and the intervals that may have settled in
    /// it; its total goes to none of them.
    pub gaps: Vec<Gap>,
    /// Steps no anchor names.
    pub unnamed: Vec<i64>,
}

/// One market's funding rows, read for research.
#[derive(Debug)]
pub struct FundingReader {
    instrument: String,
    rows: Vec<HourRow>,
    source: Source,
    timeline: Timeline,
}

/// `PHOENIX.SOLUSDCP`, `SOLUSDCP` and `SOL` are all
/// (`PHOENIX.SOLUSDCP`, `SOLUSDCP`, `SOL`): the instrument, the folder and
/// the symbol. The instrument and the folder follow the naming rule (the
/// symbol uppercased), so `kBONK` is (`PHOENIX.KBONKUSDCP`, `KBONKUSDCP`,
/// `kBONK`). A folder or instrument gives its upper-case symbol (`KBONK`
/// for `KBONKUSDCP`), not always Phoenix's spelling: reading an archive
/// takes that from the segments' market definition.
pub fn names_of(market: &str) -> (String, String, String) {
    let folder = market.strip_prefix("PHOENIX.").unwrap_or(market);
    let symbol = folder.strip_suffix("USDCP").unwrap_or(folder);
    let folder = market_dir_of(symbol);
    (format!("PHOENIX.{folder}"), folder, symbol.to_owned())
}

impl FundingReader {
    /// One market's segments of the live archive under `root` (the folder
    /// holding `phoenix/`), every row in file order. The first socket
    /// row after a hole starts a new chain. Refuses a segment
    /// that is not the live funding stream of this instrument, a row of
    /// another symbol than its segment's definition spells (exactly:
    /// `kBONK`, not `KBONK`), and rows out of receive order, naming the
    /// file and the row.
    pub fn open(root: &Path, market: &str, options: ReadOptions) -> Result<Self> {
        let (instrument, folder, _) = names_of(market);
        let archive = Archive::open(root)?;
        let segments = archive.live_segments(Stream::Funding, &folder, options.segments)?;
        if segments.is_empty() {
            bail!(
                "{}: no funding segments under phoenix/funding/{folder}",
                root.display()
            );
        }
        let mut rows = Vec::new();
        let mut last: Option<(i64, String)> = None;
        let mut coverage = FundingCoverage::default();
        for (segment, symbol) in segments {
            let file = segment.path.display().to_string();
            let mut read = segment.rows(funding_row)?;
            coverage.read(&segment, &mut read);
            for (at, row) in read.into_iter().enumerate() {
                if row.symbol != symbol {
                    bail!("{file}: row {at} is {}'s, not {symbol}'s", row.symbol);
                }
                if let Some((before, before_file)) = &last {
                    if row.received_ns < *before {
                        bail!(
                            "{file}: row {at} was received at {} ns, before the row before it ({before} ns, in {before_file}): rows out of receive order",
                            row.received_ns
                        );
                    }
                }
                last = Some((row.received_ns, file.clone()));
                rows.push(row);
            }
        }
        Ok(Self::build(instrument, rows, Source::LiveArchive))
    }

    /// A reader over rows from elsewhere (tests, other sources), in receive
    /// order, of the market `market` spelled as Phoenix spells it (`kBONK`).
    /// Refuses a row of another symbol or out of order, naming it.
    pub fn from_rows(market: &str, rows: Vec<HourRow>, source: Source) -> Result<Self> {
        let (instrument, _, symbol) = names_of(market);
        for (at, pair) in rows.windows(2).enumerate() {
            if pair[1].received_ns < pair[0].received_ns {
                bail!(
                    "row {} was received at {} ns, before row {at} ({} ns): rows out of receive order",
                    at + 1,
                    pair[1].received_ns,
                    pair[0].received_ns
                );
            }
        }
        if let Some((at, row)) = rows
            .iter()
            .enumerate()
            .find(|(_, row)| row.symbol != symbol)
        {
            bail!("row {at} is {}'s, not {symbol}'s", row.symbol);
        }
        Ok(Self::build(instrument, rows, source))
    }

    fn build(instrument: String, rows: Vec<HourRow>, source: Source) -> Self {
        let timeline = Timeline::build(&rows);
        Self {
            instrument,
            rows,
            source,
            timeline,
        }
    }

    pub fn instrument(&self) -> &str {
        &self.instrument
    }

    pub fn rows(&self) -> &[HourRow] {
        &self.rows
    }

    pub fn source(&self) -> &Source {
        &self.source
    }

    /// The receive times of the first and last rows.
    pub fn span(&self) -> Option<(i64, i64)> {
        Some((*self.timeline.times.first()?, *self.timeline.times.last()?))
    }

    /// What was known at receive time `t_ns`: only rows received by then.
    pub fn as_of(&self, t_ns: i64) -> FundingView {
        self.view(Knowledge::AsOf(t_ns), Window::default())
    }

    /// Hindsight over every row, for evaluation only.
    pub fn final_view(&self) -> FundingView {
        self.view(Knowledge::Final, Window::default())
    }

    /// The hours `knowledge` lists inside `window`: every hour an interval
    /// falls in and every hour inside the rows' span, and with a bounded
    /// window every hour of it, unknown when nothing names it.
    pub fn view(&self, knowledge: Knowledge, window: Window) -> FundingView {
        let k = self.prefix(knowledge);
        let mut hours = self.timeline.listed_hours(k);
        hours.retain(|hour| window.contains(*hour));
        if let (Some(from), Some(to)) = (window.from_s, window.to_s) {
            let mut hour = hour_of(from + HOUR - 1);
            while hour < to {
                hours.insert(hour);
                hour += HOUR;
            }
        } else if window.from_s.is_some() || window.to_s.is_some() {
            if let Some(k) = k {
                let (first, last) = (self.timeline.times[0], self.timeline.times[k]);
                let from = window.from_s.unwrap_or(hour_of(first.div_euclid(NS)));
                let to = window.to_s.unwrap_or(hour_of(last.div_euclid(NS)) + HOUR);
                let mut hour = hour_of(from + HOUR - 1);
                while hour < to {
                    hours.insert(hour);
                    hour += HOUR;
                }
            }
        }
        FundingView {
            knowledge,
            hours: hours
                .into_iter()
                .map(|hour| self.hour_at(hour, k))
                .collect(),
        }
    }

    /// One hour as `knowledge` knows it.
    pub fn hour(&self, hour_s: i64, knowledge: Knowledge) -> FundingHour {
        self.hour_at(hour_of(hour_s), self.prefix(knowledge))
    }

    /// The hour's answers over time, oldest first, each with the receive
    /// time it first held at.
    pub fn revisions(&self, hour_s: i64) -> Vec<(i64, FundingHour)> {
        let hour = hour_of(hour_s);
        self.timeline
            .changes(hour)
            .into_iter()
            .map(|k| (self.timeline.times[k], self.hour_at(hour, Some(k))))
            .collect()
    }

    /// Receive spans with joined socket rows, and the gaps between them,
    /// over every row.
    pub fn coverage(&self) -> Coverage {
        self.coverage_at(Knowledge::Final)
    }

    /// The rows `knowledge` reads: those received by its time, or every
    /// row.
    pub fn rows_at(&self, knowledge: Knowledge) -> &[HourRow] {
        match self.prefix(knowledge) {
            Some(k) => &self.rows[..self.timeline.ends[k]],
            None => &[],
        }
    }

    /// [`Self::coverage`] from only the rows `knowledge` reads: a gap or an
    /// unnamed step received later is not in it.
    pub fn coverage_at(&self, knowledge: Knowledge) -> Coverage {
        let prefix;
        let read = match knowledge {
            Knowledge::Final => &self.timeline.last_read,
            Knowledge::AsOf(_) => {
                prefix = read_hours(self.rows_at(knowledge));
                &prefix
            }
        };
        Coverage {
            runs: read.runs.clone(),
            gaps: read.gaps.clone(),
            unnamed: read.unnamed.clone(),
        }
    }

    fn prefix(&self, knowledge: Knowledge) -> Option<usize> {
        match knowledge {
            Knowledge::AsOf(t_ns) => self.timeline.prefix_at(t_ns),
            Knowledge::Final => self.timeline.last_prefix(),
        }
    }

    fn hour_at(&self, hour: i64, k: Option<usize>) -> FundingHour {
        let held = self.timeline.held(hour, k);
        let mut out = FundingHour {
            instrument: self.instrument.clone(),
            hour_s: hour,
            interval_start_s: hour,
            interval_starts: Vec::new(),
            interval_seconds: None,
            status: Status::Unknown(UnknownReason::NotRecorded),
            step_quote_lots_per_base_lot: None,
            steps: Vec::new(),
            settlement_mark: None,
            rate: None,
            observed_ns: None,
            knowable_ns: held.since_ns,
            revision: held.revision,
            source: self.source.clone(),
        };
        let answer = match held.state {
            State::Unlisted(reason) => {
                out.status = Status::Unknown(reason);
                return out;
            }
            State::Listed(answer) => answer,
        };
        let HourAnswer {
            reading,
            starts,
            step_rows,
            step_starts,
            interval_seconds,
            zero_proof_ns,
        } = answer;
        out.interval_start_s = starts.last().copied().unwrap_or(hour);
        out.interval_starts = starts;
        out.interval_seconds = interval_seconds;
        out.steps = step_rows
            .iter()
            .zip(&step_starts)
            .map(|(at, start)| self.step_ref(*at, *start))
            .collect();
        out.settlement_mark = out
            .steps
            .last()
            .and_then(|step| step.settlement_mark.clone());
        match reading {
            Reading::Observed { steps } => {
                out.status = Status::Observed;
                out.step_quote_lots_per_base_lot = steps
                    .iter()
                    .try_fold(0_i64, |sum, step| sum.checked_add(*step));
                out.observed_ns = out.steps.iter().map(|step| step.received_ns).max();
                if let ([step], Some(row)) = (out.steps.as_slice(), step_rows.first()) {
                    let row = &self.rows[*row];
                    out.rate = row.settlement_mark_price_ticks.and_then(|ticks| {
                        let denominator =
                            i128::from(ticks).checked_mul(i128::from(row.tick_size))?;
                        (denominator != 0).then_some(Rate {
                            numerator: i128::from(step.step),
                            denominator,
                        })
                    });
                }
            }
            Reading::ConfirmedZero => {
                out.status = Status::ConfirmedZero;
                out.step_quote_lots_per_base_lot = Some(0);
                out.observed_ns = zero_proof_ns;
            }
            Reading::Unknown { reason } => out.status = Status::Unknown(reason),
            Reading::Unsupported => {
                out.status = Status::Unsupported {
                    interval_seconds: out.interval_seconds,
                };
            }
        }
        out
    }

    fn step_ref(&self, at: usize, interval_start_s: i64) -> StepRef {
        let row = &self.rows[at];
        debug_assert_eq!(row.kind, RowKind::CumulativeStep);
        let previous = row.previous.unwrap_or(row.counter);
        StepRef {
            step: row.step.unwrap_or(row.counter - previous),
            previous,
            counter: row.counter,
            received_ns: row.received_ns,
            interval_start_s,
            slot: row.slot,
            row_index: at,
            settlement_mark: row
                .settlement_mark_price
                .as_ref()
                .map(|text| SettlementMark {
                    text: text.clone(),
                    ticks: row.settlement_mark_price_ticks,
                }),
        }
    }
}
