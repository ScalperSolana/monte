//! The mark stream checked on its own and against the book stream.
//!
//! **Row checks**, over every row of the mark segments read: each header
//! names the `mark` stream and the market, and carries a market definition;
//! each segment opens with a row; rows name the market, are in receive order,
//! and their `(slot, slotIndex)` (where both are set) strictly increase; no
//! row repeats the last row's mark, mark slot and oracle within a segment;
//! every price and open interest is well formed by the recorder's own value
//! rule; and `markPriceTicks × price_tick` equals `markPrice` where the
//! ticks are set, exactly or within float noise (10^-15 of the price, as
//! the recorder takes a price a double or two off its tick), while a mark
//! on the tick always has them.
//!
//! **Mid classes**, for each row received inside the window: the row's
//! `midPrice`, rounded to the nearest half tick (so float noise such as
//! `58.105000000000004` is equal), against the mid of the newest two-sided
//! image at or before the row's `(slot, slotIndex)` (a null `slotIndex`
//! sorts first in its slot), in exact half ticks. The image is taken from
//! the run of touching events segments that covers the row's receive time:
//! after a hole (a restart), neither an image from before it nor the new
//! run's first image, which can be keyed a slot or two before the old run's
//! last stats frame, stands for the other run's book. The images received
//! within 1.5 s that the classes below compare with are that run's too: an
//! image of another run, however close in time, explains nothing.
//!
//! - **equal**;
//! - **leads**: equal to the mid of an image received within 1.5 s after
//!   the row, or keyed after it. Stats frames see a book change about
//!   0.45 s before the image that carries it, so the newest image at the
//!   row's key is often one too early;
//! - **lags**: equal only to the mid of an older image received within
//!   1.5 s before the row and keyed at or before it: the row's mid is
//!   behind the book (a mid carried from an earlier frame would read so);
//! - **intermediate**: inside the range of the mids of the images received
//!   within 1.5 s: a book state between two images that no image showed;
//! - **unexplained**: anything else;
//! - not compared: **no mid** (no `midPrice` or no `slot`), **no image
//!   before** (none at or before the key in the row's run of segments, as
//!   after a restart), and **outside the book segments** (no coverage).
//!
//! One-sided and empty images are skipped. A run of
//! differing rows (leads, lags, intermediate or unexplained) lasts from
//! its first row to the row that clears it, or to its last row when a hole
//! between mark segments or the window's end cuts it.
//!
//! **The check fails** on any row-check failure, a mark row outside the
//! book's segments, an image level off the tick, a market with only one of
//! the two streams, no row compared for a market or in all, a run of
//! One-sided and empty images are skipped. A run of
//! differing rows over 10 s, unexplained rows over 0.5% of a market's
//! compared rows, lagging rows over [`MAX_LAGS_SHARE`] of them, or (when
//! asked for, with both window bounds) more of the window than a limit not
//! covered by both the mark and the events segments. Measured over 13.75 h of nine markets (21-22 December
//! 2026): the longest run was 4 rows (4.0 s) and the most unexplained
//! 0.26% (HYPE).

use super::archive::MarkRecord;
use super::decimal::Exact;
use super::mark_rows::{Tally, check_rows, header_definition};
use serde::Serialize;
use std::collections::BTreeMap;

const NS: i64 = 1_000_000_000;
/// How far from a row, by receive time, an image may be received and still
/// explain its mid.
pub const NEAR_NS: i64 = 1_500_000_000;
/// The longest run of differing rows that passes: 2.5 times the 4.0 s
/// measured.
pub const MAX_RUN_NS: i64 = 10 * NS;
/// The largest share of a market's compared rows that may be unexplained:
/// about twice the 0.26% measured.
pub const MAX_UNEXPLAINED_SHARE: f64 = 0.005;
/// The largest share of a market's compared rows that may lag the book
/// (equal only to an image received before the row and keyed at or
/// before it, while the newest image at its key differs): about twice the
/// most measured, 0.107% (HYPE, 22 December 2026 08:00-12:15; 0.092% over
/// the 18.35 hours to 12:15). A mid carried one frame late lags on every
/// change of a busy book's mid, about 1-2% of its rows.
pub const MAX_LAGS_SHARE: f64 = 0.0025;
/// Examples kept per class and market.
pub const MAX_EXAMPLES: usize = 10;

/// A segment file's header: what the recorder wrote at its top.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Header {
    pub path: String,
    pub start_ns: i64,
    /// `None` for a segment still open.
    pub stop_ns: Option<i64>,
    pub stream: Option<String>,
    pub symbol: Option<String>,
    /// The `market_definition` JSON.
    pub definition: Option<String>,
}

/// One segment's header and rows.
#[derive(Clone, Debug, PartialEq)]
pub struct SegmentRows<T> {
    pub header: Header,
    pub rows: Vec<T>,
}

/// A book image, as the check needs it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Image {
    pub slot: i64,
    pub slot_index: Option<i32>,
    pub received_ns: i64,
    /// The best bid and best ask prices; `None` when a side is empty.
    pub top: Option<(f64, f64)>,
}

/// One market's two streams, as read.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MarketInput {
    /// The market folder, such as `SOLUSDCP`.
    pub market: String,
    /// Whether the archive has the market's mark folder and events folder.
    pub mark_folder: bool,
    pub events_folder: bool,
    pub mark: Vec<SegmentRows<MarkRecord>>,
    pub events: Vec<SegmentRows<Image>>,
}

/// The window of rows classified, by receive time.
#[derive(Clone, Copy, Debug, Default)]
pub struct Options {
    /// Rows received at or after this (Unix ns).
    pub from_ns: Option<i64>,
    /// Rows received before this (Unix ns).
    pub to_ns: Option<i64>,
    /// Fail a market for which more of the window than this (ns) is not
    /// covered by both its mark and its events segments. Needs both
    /// `from_ns` and `to_ns`.
    pub max_unrecorded_ns: Option<i64>,
}

impl Options {
    pub fn contains(&self, received_ns: i64) -> bool {
        self.from_ns.is_none_or(|from| received_ns >= from)
            && self.to_ns.is_none_or(|to| received_ns < to)
    }
}

/// How a row's mid compares with the book.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum Class {
    Equal,
    Leads,
    Lags,
    Intermediate,
    Unexplained,
    NoImageBefore,
    NoMid,
    OutsideEvents,
}

impl Class {
    pub fn differs(self) -> bool {
        matches!(
            self,
            Self::Leads | Self::Lags | Self::Intermediate | Self::Unexplained
        )
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Equal => "equal",
            Self::Leads => "leads",
            Self::Lags => "lags",
            Self::Intermediate => "intermediate",
            Self::Unexplained => "unexplained",
            Self::NoImageBefore => "no image before",
            Self::NoMid => "no mid",
            Self::OutsideEvents => "outside the book's segments",
        }
    }
}

/// Rows per class.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub equal: usize,
    pub leads: usize,
    pub lags: usize,
    pub intermediate: usize,
    pub unexplained: usize,
    pub no_image_before: usize,
    pub no_mid: usize,
    pub outside_events: usize,
    /// Differing rows whose mid equals the next image's (by key).
    pub equal_to_next_image: usize,
}

impl Counts {
    fn add(&mut self, class: Class) {
        *match class {
            Class::Equal => &mut self.equal,
            Class::Leads => &mut self.leads,
            Class::Lags => &mut self.lags,
            Class::Intermediate => &mut self.intermediate,
            Class::Unexplained => &mut self.unexplained,
            Class::NoImageBefore => &mut self.no_image_before,
            Class::NoMid => &mut self.no_mid,
            Class::OutsideEvents => &mut self.outside_events,
        } += 1;
    }

    /// Rows whose mid was compared with an image.
    pub fn compared(&self) -> usize {
        self.equal + self.leads + self.lags + self.intermediate + self.unexplained
    }

    pub fn differing(&self) -> usize {
        self.leads + self.lags + self.intermediate + self.unexplained
    }
}

/// An image beside a row: its key, mid and when it came relative to the
/// row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ImageAt {
    pub slot: i64,
    pub slot_index: Option<i32>,
    pub mid: String,
    /// The image's receive time less the row's.
    pub after_ms: i64,
}

/// A row of one class, for the report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Example {
    pub class: Class,
    pub received_ns: i64,
    pub slot: Option<i64>,
    pub slot_index: Option<i32>,
    /// `midPrice` as recorded.
    pub mid: Option<String>,
    /// The newest image at or before the row's key, and the one after it.
    pub newest: Option<ImageAt>,
    pub next: Option<ImageAt>,
}

/// A run of consecutive differing rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Run {
    pub rows: usize,
    pub from_ns: i64,
    pub lasted_ns: i64,
}

/// One market's result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MarketReport {
    pub market: String,
    pub mark_files: usize,
    pub events_files: usize,
    /// Mark rows read (whole segments), and those inside the window.
    pub rows: usize,
    pub rows_in_window: usize,
    pub images: usize,
    pub counts: Counts,
    /// The longest run of differing rows, by time.
    pub longest_run: Option<Run>,
    /// How much of the window (both bounds given) neither stream's
    /// segments leave out, in ns: the time not covered by the mark
    /// segments and by the events segments.
    pub unrecorded_ns: Option<i64>,
    pub examples: Vec<Example>,
    /// What fails the check, one line each.
    pub problems: Vec<String>,
}

impl MarketReport {
    /// Unexplained rows as a share of the rows compared.
    pub fn unexplained_share(&self) -> f64 {
        self.share(self.counts.unexplained)
    }

    /// Lagging rows as a share of the rows compared.
    pub fn lags_share(&self) -> f64 {
        self.share(self.counts.lags)
    }

    fn share(&self, rows: usize) -> f64 {
        match self.counts.compared() {
            0 => 0.0,
            compared => rows as f64 / compared as f64,
        }
    }
}

/// The whole check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Report {
    pub markets: Vec<MarketReport>,
    /// Problems not of one market.
    pub problems: Vec<String>,
}

impl Report {
    /// Every problem, the markets' prefixed with their folder.
    pub fn all_problems(&self) -> Vec<String> {
        let mut all = self.problems.clone();
        for market in &self.markets {
            all.extend(
                market
                    .problems
                    .iter()
                    .map(|problem| format!("{}: {problem}", market.market)),
            );
        }
        all
    }

    pub fn passed(&self) -> bool {
        self.all_problems().is_empty()
    }
}

/// The time as `2026-12-22T01:02:03.456Z`.
pub fn show_time(ns: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(ns)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// Segments in order, numbered by run of touching ones: a hole between two
/// (as at a restart) starts a new number.
fn chains(headers: &[&Header]) -> Vec<usize> {
    let mut numbers = Vec::with_capacity(headers.len());
    let mut chain = 0;
    let mut stop: Option<i64> = None;
    for header in headers {
        if stop.is_some_and(|stop| header.start_ns > stop) {
            chain += 1;
        }
        let this_stop = header.stop_ns.unwrap_or(i64::MAX);
        stop = Some(stop.map_or(this_stop, |stop| stop.max(this_stop)));
        numbers.push(chain);
    }
    numbers
}

/// An image with a mid, keyed.
#[derive(Clone, Copy)]
struct Keyed {
    key: (i64, i32),
    received_ns: i64,
    /// Best bid plus best ask, in ticks: the mid in half ticks.
    halves: i128,
    chain: usize,
}

/// A price as whole ticks; `None` off the tick.
fn price_ticks(price: f64, tick: f64) -> Option<i128> {
    let ticks = price / tick;
    let whole = ticks.round();
    ((ticks - whole).abs() <= 1e-6 && whole.is_finite()).then_some(whole as i128)
}

/// The length of `[from, to)` that the union of `spans` leaves out.
fn uncovered(from: i64, to: i64, spans: &mut [(i64, i64)]) -> i64 {
    spans.sort_unstable();
    let mut reach = from;
    let mut missing = 0;
    for &(start, stop) in spans.iter() {
        if start > reach {
            missing += start.min(to) - reach;
        }
        reach = reach.max(stop);
        if reach >= to {
            return missing;
        }
    }
    missing + (to - reach).max(0)
}

/// How much of `[from, to)` is not covered by both streams: the mark
/// segments, and the events segments.
fn unrecorded(from: i64, to: i64, input: &MarketInput) -> i64 {
    let span = |header: &Header| (header.start_ns, header.stop_ns.unwrap_or(i64::MAX));
    let mut mark: Vec<(i64, i64)> = input.mark.iter().map(|s| span(&s.header)).collect();
    let mut events: Vec<(i64, i64)> = input.events.iter().map(|s| span(&s.header)).collect();
    // Covered by both: the window less what either leaves out, counting a
    // stretch both leave out once.
    let mut both: Vec<(i64, i64)> = Vec::new();
    mark.sort_unstable();
    events.sort_unstable();
    for &(mark_start, mark_stop) in &mark {
        for &(start, stop) in &events {
            let (low, high) = (mark_start.max(start), mark_stop.min(stop));
            if low < high {
                both.push((low, high));
            }
        }
    }
    uncovered(from, to, &mut both)
}

/// The book's images with a mid, by run of touching segments and then by
/// key, and the receive span of each run of touching segments.
fn book(
    market: &str,
    segments: &[SegmentRows<Image>],
    problems: &mut Vec<String>,
) -> (Vec<Keyed>, Vec<(i64, i64, usize)>) {
    let headers: Vec<&Header> = segments.iter().map(|segment| &segment.header).collect();
    let numbers = chains(&headers);
    let mut spans: Vec<(i64, i64, usize)> = Vec::new();
    let mut images = Vec::new();
    let mut tally = Tally::default();
    for (segment, chain) in segments.iter().zip(numbers) {
        let header = &segment.header;
        let stop = header.stop_ns.unwrap_or(i64::MAX);
        match spans.last_mut() {
            Some(span) if span.2 == chain => span.1 = span.1.max(stop),
            _ => spans.push((header.start_ns, stop, chain)),
        }
        let Some((_, tick)) = header_definition(header, "events", market, problems) else {
            continue;
        };
        let tick = tick.to_string().parse::<f64>().unwrap_or(f64::NAN);
        for (at, image) in segment.rows.iter().enumerate() {
            let Some((bid, ask)) = image.top else {
                continue;
            };
            let (Some(bid), Some(ask)) = (price_ticks(bid, tick), price_ticks(ask, tick)) else {
                tally.note("image prices off the tick", || {
                    format!("{} row {at}", header.path)
                });
                continue;
            };
            images.push(Keyed {
                key: (image.slot, image.slot_index.unwrap_or(-1)),
                received_ns: image.received_ns,
                halves: bid + ask,
                chain,
            });
        }
    }
    problems.extend(tally.lines());
    images.sort_by_key(|image| (image.chain, image.key));
    (images, spans)
}

fn show_halves(halves: i128, tick: Exact) -> String {
    tick.checked_mul(halves)
        .and_then(Exact::half)
        .map_or_else(|| "?".to_owned(), |mid| mid.to_string())
}

/// One market.
pub fn check_market(input: &MarketInput, options: &Options) -> MarketReport {
    let market = input.market.as_str();
    let mut problems = Vec::new();
    if !input.events_folder {
        problems.push("only in the mark stream: no events folder".to_owned());
    }
    if !input.mark_folder {
        problems.push("only in the events stream: no mark folder".to_owned());
    }
    let ticks = check_rows(market, &input.mark, &mut problems);
    let (images, spans) = book(market, &input.events, &mut problems);
    let mut by_time: Vec<(i64, i128, usize, (i64, i32))> = images
        .iter()
        .map(|image| (image.received_ns, image.halves, image.chain, image.key))
        .collect();
    by_time.sort_unstable();
    let mark_headers: Vec<&Header> = input.mark.iter().map(|segment| &segment.header).collect();
    let mark_chains = chains(&mark_headers);

    let mut counts = Counts::default();
    let mut examples: BTreeMap<Class, Vec<Example>> = BTreeMap::new();
    let mut longest: Option<Run> = None;
    let mut run: Option<(Run, usize, i64)> = None;
    let mut close = |run: &mut Option<(Run, usize, i64)>, end_ns: i64| {
        if let Some((mut done, _, _)) = run.take() {
            done.lasted_ns = end_ns - done.from_ns;
            if longest.is_none_or(|longest| done.lasted_ns > longest.lasted_ns) {
                longest = Some(done);
            }
        }
    };
    let mut rows = 0;
    let mut rows_in_window = 0;
    for ((segment, tick), mark_chain) in input.mark.iter().zip(&ticks).zip(mark_chains) {
        rows += segment.rows.len();
        for row in segment
            .rows
            .iter()
            .filter(|row| options.contains(row.received_ns))
        {
            rows_in_window += 1;
            if run.is_some_and(|(_, chain, _)| chain != mark_chain) {
                let last = run.map_or(0, |(_, _, last)| last);
                close(&mut run, last);
            }
            let image_at = |index: usize| {
                images.get(index).map(|image| ImageAt {
                    slot: image.key.0,
                    slot_index: (image.key.1 >= 0).then_some(image.key.1),
                    mid: tick
                        .map_or_else(|| "?".to_owned(), |tick| show_halves(image.halves, tick)),
                    after_ms: (image.received_ns - row.received_ns) / 1_000_000,
                })
            };
            let next_of = |index: usize| {
                (index + 1 < images.len() && images[index + 1].chain == images[index].chain)
                    .then_some(index + 1)
            };
            let mut newest = None;
            let class = 'class: {
                let (Some(slot), Some(mid), Some(tick)) = (row.slot, &row.mid_price, tick) else {
                    break 'class Class::NoMid;
                };
                let Some(stats) =
                    Exact::parse_number(mid).and_then(|mid| mid.nearest_halves(*tick))
                else {
                    break 'class Class::NoMid;
                };
                let Some(&(_, _, chain)) = spans
                    .iter()
                    .find(|(start, stop, _)| (*start..=*stop).contains(&row.received_ns))
                else {
                    break 'class Class::OutsideEvents;
                };
                let key = (slot, row.slot_index.unwrap_or(-1));
                let at = images.partition_point(|image| (image.chain, image.key) <= (chain, key));
                let Some(index) = at
                    .checked_sub(1)
                    .filter(|&index| images[index].chain == chain)
                else {
                    break 'class Class::NoImageBefore;
                };
                newest = Some(index);
                if images[index].halves == stats {
                    break 'class Class::Equal;
                }
                if next_of(index).is_some_and(|next| images[next].halves == stats) {
                    counts.equal_to_next_image += 1;
                }
                // Only the row's own run of segments can explain it: an
                // image of another recorder run, however close in time, is
                // another run's book.
                let near: Vec<(i64, i128, usize, (i64, i32))> = by_time[by_time
                    .partition_point(|(at, ..)| *at < row.received_ns - NEAR_NS)
                    ..by_time.partition_point(|(at, ..)| *at <= row.received_ns + NEAR_NS)]
                    .iter()
                    .filter(|(_, _, image_chain, _)| *image_chain == chain)
                    .copied()
                    .collect();
                let after = |(at, _, _, image_key): &(i64, i128, usize, (i64, i32))| {
                    *at > row.received_ns || *image_key > key
                };
                if near.iter().any(|image| image.1 == stats && after(image)) {
                    Class::Leads
                } else if near.iter().any(|image| image.1 == stats) {
                    Class::Lags
                } else if near.iter().any(|image| image.1 < stats)
                    && near.iter().any(|image| image.1 > stats)
                {
                    Class::Intermediate
                } else {
                    Class::Unexplained
                }
            };
            counts.add(class);
            if class == Class::Equal {
                close(&mut run, row.received_ns);
            } else if class.differs() {
                match &mut run {
                    Some((current, _, last)) => {
                        current.rows += 1;
                        *last = row.received_ns;
                    }
                    None => {
                        run = Some((
                            Run {
                                rows: 1,
                                from_ns: row.received_ns,
                                lasted_ns: 0,
                            },
                            mark_chain,
                            row.received_ns,
                        ));
                    }
                }
            }
            let kept = examples.entry(class).or_default();
            if class != Class::Equal && kept.len() < MAX_EXAMPLES {
                kept.push(Example {
                    class,
                    received_ns: row.received_ns,
                    slot: row.slot,
                    slot_index: row.slot_index,
                    mid: row.mid_price.clone(),
                    newest: newest.and_then(image_at),
                    next: newest.and_then(next_of).and_then(image_at),
                });
            }
        }
    }
    let last = run.map_or(0, |(_, _, last)| last);
    close(&mut run, last);

    if counts.outside_events > 0 {
        let first = examples
            .get(&Class::OutsideEvents)
            .and_then(|kept| kept.first())
            .map_or_else(String::new, |example| show_time(example.received_ns));
        problems.push(format!(
            "{} mark rows outside every events segment (first at {first})",
            counts.outside_events
        ));
    }
    let unrecorded_ns = options
        .from_ns
        .zip(options.to_ns)
        .map(|(from, to)| unrecorded(from, to, input));
    if let Some(limit) = options.max_unrecorded_ns {
        match unrecorded_ns {
            Some(missing) if missing > limit => problems.push(format!(
                "{:.1} s of the window not recorded in both the mark and the events streams, over the limit of {:.1} s",
                missing as f64 / NS as f64,
                limit as f64 / NS as f64
            )),
            Some(_) => {}
            None => problems.push("a recorded-time limit needs both --from and --to".to_owned()),
        }
    }
    let report = MarketReport {
        market: market.to_owned(),
        mark_files: input.mark.len(),
        events_files: input.events.len(),
        rows,
        rows_in_window,
        images: images.len(),
        counts,
        longest_run: longest,
        unrecorded_ns,
        examples: examples.into_values().flatten().collect(),
        problems,
    };
    finish(report)
}

/// The market's limits.
fn finish(mut report: MarketReport) -> MarketReport {
    if report.counts.compared() == 0 {
        report.problems.push("no row compared".to_owned());
    }
    if let Some(run) = report.longest_run.filter(|run| run.lasted_ns > MAX_RUN_NS) {
        report.problems.push(format!(
            "{} differing rows from {} lasted {:.1} s, over the {} s limit",
            run.rows,
            show_time(run.from_ns),
            run.lasted_ns as f64 / NS as f64,
            MAX_RUN_NS / NS
        ));
    }
    let lags = report.lags_share();
    if lags > MAX_LAGS_SHARE {
        report.problems.push(format!(
            "{} lagging rows, {:.3}% of {} compared, over the {}% limit",
            report.counts.lags,
            lags * 100.0,
            report.counts.compared(),
            MAX_LAGS_SHARE * 100.0
        ));
    }
    let share = report.unexplained_share();
    if share > MAX_UNEXPLAINED_SHARE {
        report.problems.push(format!(
            "{} unexplained rows, {:.3}% of {} compared, over the {}% limit",
            report.counts.unexplained,
            share * 100.0,
            report.counts.compared(),
            MAX_UNEXPLAINED_SHARE * 100.0
        ));
    }
    report
}

/// Every market of `markets`.
pub fn check(markets: &[MarketInput], options: &Options) -> Report {
    report_of(
        markets
            .iter()
            .map(|market| check_market(market, options))
            .collect(),
    )
}

/// The whole check from each market's result.
pub fn report_of(markets: Vec<MarketReport>) -> Report {
    let mut problems = Vec::new();
    if markets.is_empty() {
        problems.push("no market to check".to_owned());
    } else if markets.iter().all(|market| market.counts.compared() == 0) {
        problems.push("no row compared in any market".to_owned());
    }
    Report { markets, problems }
}
