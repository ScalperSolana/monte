//! Reading a market's funding rows back: every hour observed, a confirmed
//! zero or unknown, by the rule in `docs/venues/market-data/phoenix.md`
//! (Funding, "Reading it").
//!
//! The rule takes [`HourRow`]s, the fields of `phoenix_funding.avsc` it
//! needs, so the recorder's tests (from the rows the recorder wrote), the
//! archive checker (from the rows in the Avro files) and the research
//! reader (`phoenix::research`, which reads every prefix of the rows again)
//! read the same way.

use super::FUNDING_INTERVAL_SECONDS;
use super::row::FundingRow;
pub use super::row::RowKind;
use std::collections::{BTreeMap, BTreeSet, HashMap};

const NS: i64 = 1_000_000_000;

#[cfg(test)]
#[path = "hours_reference.rs"]
mod reference;

/// The fields of one funding row the reading rule and the checker use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HourRow {
    pub kind: RowKind,
    pub received_ns: i64,
    /// `None` on a socket row whose frame gave no `slot`; 0 on an
    /// anchor-written seed.
    pub slot: Option<i64>,
    /// Phoenix's symbol, such as `SOL`.
    pub symbol: String,
    /// `cumulativeFundingQuoteLotsPerBaseLot`.
    pub counter: i64,
    /// `previousCumulative`.
    pub previous: Option<i64>,
    /// `stepQuoteLotsPerBaseLot`.
    pub step: Option<i64>,
    /// `fundingStartIntervalTimestamp`, Unix seconds.
    pub funding_start_interval: Option<i64>,
    /// `chainContinues`: `None` on anchor rows, anchor-written seeds and
    /// files written before the field existed.
    pub chain_continues: Option<bool>,
    pub funding_interval_seconds: Option<i32>,
    /// `settlementMarkPrice`, the exact text.
    pub settlement_mark_price: Option<String>,
    pub settlement_mark_price_ticks: Option<i64>,
    /// One price tick in quote lots per base lot.
    pub tick_size: i64,
    /// A base lot is `10^-base_lots_decimals` base units.
    pub base_lots_decimals: i32,
}

impl From<&FundingRow> for HourRow {
    fn from(row: &FundingRow) -> Self {
        Self {
            kind: row.kind,
            received_ns: row.received_ns,
            slot: row.slot,
            symbol: row.symbol.clone(),
            counter: row.counter,
            previous: row.previous,
            step: row.step,
            funding_start_interval: row.funding_start_interval,
            chain_continues: row.chain_continues,
            funding_interval_seconds: row.funding_interval_seconds,
            settlement_mark_price: row.settlement_mark_price.clone(),
            settlement_mark_price_ticks: row.settlement_mark_price_ticks,
            tick_size: row.tick_size,
            base_lots_decimals: row.base_lots_decimals,
        }
    }
}

/// What the rows say about one funding interval.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Interval {
    /// Settled by these exact `CumulativeStep`s, in order.
    Observed(Vec<i64>),
    /// No step, and joined socket rows run across the settlement.
    ConfirmedZero,
    /// No proof either way.
    Unknown,
    /// An anchor naming it gave a `fundingIntervalSeconds` other than 3,600:
    /// the hourly reading does not apply.
    Unsupported,
}

/// Two consecutive socket rows the chain does not join: the counter change
/// between them, and the intervals that may have settled in between.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gap {
    pub from: i64,
    pub to: i64,
    pub total: i64,
    pub intervals: Vec<i64>,
}

/// One market's rows, read.
#[derive(Debug, Default)]
pub struct Read {
    /// Every interval the rows say anything about, by its start (Unix
    /// seconds).
    pub intervals: BTreeMap<i64, Interval>,
    pub gaps: Vec<Gap>,
    /// Observed steps no anchor names.
    pub unnamed: Vec<i64>,
    /// The hours an unnamed step may belong to (and which are therefore
    /// unknown), by start.
    pub unnamed_hours: BTreeSet<i64>,
    /// For each observed interval, the index in the rows read of each of
    /// its `CumulativeStep`s, in the order of its steps.
    pub observed_rows: BTreeMap<i64, Vec<usize>>,
    /// Runs of joined socket rows, as (first, last) receive times, in
    /// order.
    pub runs: Vec<(i64, i64)>,
    /// For each confirmed zero, the receive time of the joined socket row
    /// that proves it: the first one [`ZERO_MARGIN_NS`] after both its
    /// start and the first anchor naming it, in a run from before the
    /// earliest time a payment it names can be received ([`NAMING_LEAD_NS`]
    /// before its start).
    pub zero_proofs: BTreeMap<i64, i64>,
}

/// How long after both an interval's start and the first anchor naming it a
/// joined socket row must come for an interval with no step to be a zero:
/// REST can lead the socket by seconds, and a frame can come up to 30 s
/// after the one before it.
pub const ZERO_MARGIN_NS: i64 = 60 * NS;

/// How long before an hour a step that hour names may be received: a
/// receive clock a little behind Phoenix's. An hour names a step received
/// from this long before it to its end, and no other; for the same reason a
/// zero needs joined rows from before this long before the hour, and a gap
/// ending this long before it or later may hold its payment.
pub const NAMING_LEAD_NS: i64 = 60 * NS;

/// Whether a row came from the socket: a `CumulativeStep`, or a
/// `SegmentSeed` written from a stats frame (`chainContinues` set, or in a
/// file from before that field, slot above 0). An anchor-written seed has
/// slot 0 and no `chainContinues`; a socket seed's slot may be null.
pub fn from_socket(row: &HourRow) -> bool {
    row.kind == RowKind::CumulativeStep
        || (row.kind == RowKind::SegmentSeed
            && (row.chain_continues.is_some() || row.slot.is_some_and(|slot| slot > 0)))
}

/// Whether `row` continues the chain from the socket row `before`: a step
/// from its counter, or a seed marked as continuing at the same counter. A
/// row whose `chainContinues` is false never does: the recorder writes it on
/// the first frame after a connect or a break, and the archive reader gives
/// it to the first socket row after a hole in the files (a step's change is
/// then the gap's too).
fn joined(before: &HourRow, row: &HourRow) -> bool {
    row.chain_continues != Some(false)
        && match row.kind {
            RowKind::CumulativeStep => row.previous == Some(before.counter),
            _ => row.chain_continues == Some(true) && row.counter == before.counter,
        }
}

/// Read one market's rows, in receive order, as the documented rule reads
/// them. Payments come only from socket rows: a joined `CumulativeStep` is
/// an observed payment, and any change across two socket rows that are not
/// joined is a gap's total, which no interval takes. Anchors only identify
/// intervals: an observed payment's is the first anchor showing its new
/// counter, with an interval start no earlier than the latest one an anchor
/// before the payment showed with its old counter, and that can name it: an
/// hour names only a payment received from [`NAMING_LEAD_NS`] before it to
/// its end, so a counter that comes back to a value an earlier hour's anchor
/// showed is never named by that anchor. A payment no anchor names is
/// unnamed, and the hours it may belong to (the one it was received in, and
/// the next when it came within [`NAMING_LEAD_NS`] of it), named by an
/// anchor or not, are unknown. An interval with no payment is a confirmed
/// zero only when joined socket rows run from before [`NAMING_LEAD_NS`]
/// before its start (the earliest a payment it names can be received) to
/// [`ZERO_MARGIN_NS`] after both its start and the first anchor naming it;
/// otherwise it is unknown. An interval any anchor gave a
/// `fundingIntervalSeconds` other than 3,600 for is unsupported. A gap
/// lists every hour that may have settled inside it, named by an anchor or
/// not, each unknown: every hour whose payment could be received from
/// [`NAMING_LEAD_NS`] before it to [`ZERO_MARGIN_NS`] after it, up to and
/// including the frame after the gap, which may carry it.
///
/// An `IntervalAnchor` row without a `fundingStartIntervalTimestamp` names
/// nothing and is passed over; the recorder writes none.
pub fn read_hours(rows: &[HourRow]) -> Read {
    // Runs of joined socket rows: the receive time of each of their rows.
    let mut runs: Vec<Vec<i64>> = Vec::new();
    // (row index, step, counter before, counter after, receive time) of
    // observed steps.
    let mut payments = Vec::new();
    // (counter before, counter after, receive time before, receive time after).
    let mut breaks = Vec::new();
    let mut previous: Option<&HourRow> = None;
    for (at, row) in rows.iter().enumerate() {
        if !from_socket(row) {
            continue;
        }
        match previous {
            Some(before) if joined(before, row) => {
                // A previous socket row always opened a run.
                if let Some(run) = runs.last_mut() {
                    run.push(row.received_ns);
                }
                if row.kind == RowKind::CumulativeStep {
                    payments.push((
                        at,
                        row.counter - before.counter,
                        before.counter,
                        row.counter,
                        row.received_ns,
                    ));
                }
            }
            Some(before) => {
                breaks.push((
                    before.counter,
                    row.counter,
                    before.received_ns,
                    row.received_ns,
                ));
                runs.push(vec![row.received_ns]);
            }
            None => runs.push(vec![row.received_ns]),
        }
        previous = Some(row);
    }
    // Each anchor's (row index, interval start), by the counter it shows, in
    // row order; and for each interval start, the first anchor's receive
    // time and whether every anchor naming it gave an hourly interval.
    let mut by_counter: HashMap<i64, Vec<(usize, i64)>> = HashMap::new();
    let mut starts: BTreeMap<i64, (i64, bool)> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        if row.kind != RowKind::IntervalAnchor {
            continue;
        }
        let Some(start) = row.funding_start_interval else {
            continue;
        };
        by_counter.entry(row.counter).or_default().push((at, start));
        let hourly = row.funding_interval_seconds == Some(3_600);
        let entry = starts.entry(start).or_insert((row.received_ns, hourly));
        entry.0 = entry.0.min(row.received_ns);
        entry.1 &= hourly;
    }
    let hour_ns = i64::from(FUNDING_INTERVAL_SECONDS) * NS;
    // Whether the hour starting at `start` (Unix seconds) can name a step
    // received at `received_ns`.
    let names = |start: i64, received_ns: i64| {
        (start * NS - NAMING_LEAD_NS..start * NS + hour_ns).contains(&received_ns)
    };
    let mut read = Read::default();
    let mut observed: BTreeMap<i64, Vec<i64>> = Default::default();
    let mut unnamed_at = Vec::new();
    for (at, step, from, to, received_ns) in payments {
        let old = by_counter
            .get(&from)
            .into_iter()
            .flatten()
            .take_while(|(anchor_at, _)| *anchor_at < at)
            .map(|(_, start)| *start)
            .max();
        match by_counter
            .get(&to)
            .into_iter()
            .flatten()
            .find(|(_, start)| old.is_none_or(|old| *start >= old) && names(*start, received_ns))
        {
            Some((_, start)) => {
                observed.entry(*start).or_default().push(step);
                read.observed_rows.entry(*start).or_default().push(at);
            }
            None => {
                read.unnamed.push(step);
                unnamed_at.push(received_ns);
            }
        }
    }
    for (start, (first_named, hourly)) in &starts {
        let start_ns = start * NS;
        let proof = (
            start_ns.max(*first_named) + ZERO_MARGIN_NS,
            start_ns - NAMING_LEAD_NS,
        );
        let interval = if !hourly {
            Interval::Unsupported
        } else if let Some(steps) = observed.get(start) {
            Interval::Observed(steps.clone())
        } else if let Some(proved_ns) = zero_proof(&runs, proof) {
            read.zero_proofs.insert(*start, proved_ns);
            Interval::ConfirmedZero
        } else {
            Interval::Unknown
        };
        read.intervals.insert(*start, interval);
    }
    // An unsupported interval is no observed one: its steps' rows are not
    // kept for it.
    read.observed_rows
        .retain(|start, _| matches!(read.intervals.get(start), Some(Interval::Observed(_))));
    // An hour that may hold a payment no anchor names is unknown, whether an
    // anchor named it or not: it is no zero, and its total is not known.
    for received_ns in unnamed_at {
        for ns in [received_ns, received_ns + NAMING_LEAD_NS] {
            let hour = ns.div_euclid(hour_ns) * hour_ns / NS;
            read.unnamed_hours.insert(hour);
            let interval = read.intervals.entry(hour).or_insert(Interval::Unknown);
            if *interval != Interval::Unsupported {
                *interval = Interval::Unknown;
                read.observed_rows.remove(&hour);
            }
        }
    }
    for (from, to, after_ns, before_ns) in breaks {
        // The interval's payment may be received from NAMING_LEAD_NS
        // before it, so a gap whose later row comes then or after may hold
        // it (that row's counter takes any change before it).
        let inside = |start: i64| {
            start * NS - NAMING_LEAD_NS <= before_ns && start * NS + ZERO_MARGIN_NS > after_ns
        };
        // Hours on the grid that may have settled in the gap and that no
        // anchor named (the recorder was down, REST with it): unknown too.
        let mut hour = ((after_ns - ZERO_MARGIN_NS).div_euclid(hour_ns) + 1) * hour_ns / NS;
        while hour * NS - NAMING_LEAD_NS <= before_ns {
            let named = read
                .intervals
                .range(hour..hour + ZERO_MARGIN_NS / NS)
                .next()
                .is_some();
            if !named && inside(hour) {
                read.intervals.insert(hour, Interval::Unknown);
            }
            hour += i64::from(FUNDING_INTERVAL_SECONDS);
        }
        // Every start inside the gap lies in this range, and is checked
        // again by `inside`.
        let lowest = (after_ns - ZERO_MARGIN_NS).div_euclid(NS);
        let highest = (before_ns + NAMING_LEAD_NS).div_euclid(NS);
        let intervals = read
            .intervals
            .range(lowest..=highest.max(lowest))
            .filter(|(start, interval)| {
                matches!(interval, Interval::Unknown | Interval::Unsupported) && inside(**start)
            })
            .map(|(start, _)| *start)
            .collect();
        read.gaps.push(Gap {
            from,
            to,
            total: to - from,
            intervals,
        });
    }
    read.zero_proofs
        .retain(|start, _| matches!(read.intervals.get(start), Some(Interval::ConfirmedZero)));
    read.runs = runs
        .iter()
        .filter_map(|run| Some((*run.first()?, *run.last()?)))
        .collect();
    read
}

/// The receive time of the first joined socket row at or after
/// `proof.0` in a run that began before `proof.1`: the row that proves an
/// interval a zero, where `proof.1` (ns) is the earliest time a payment the
/// interval names can be received.
fn zero_proof(runs: &[Vec<i64>], (after_ns, from_ns): (i64, i64)) -> Option<i64> {
    runs.iter()
        .filter(|run| run.first().is_some_and(|first| *first < from_ns))
        .find_map(|run| {
            let last = *run.last()?;
            (last >= after_ns).then(|| {
                // Rows in receive order: the first at or after the time.
                let at = run.partition_point(|received_ns| *received_ns < after_ns);
                run.get(at).copied().unwrap_or(last)
            })
        })
}
