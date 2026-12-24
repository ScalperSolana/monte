//! Every recorded funding hour against Phoenix's settled hours.
//!
//! Each market's rows are read by [`super::read_hours`], and each hour read
//! is compared with the point of the same hour in
//! `GET /v1/funding/overview` (168 hourly points per market, each stamped
//! at or a few seconds after its hour). Both sides are floored to the hour:
//! the overview's stamps, and the interval starts the anchors name, which
//! are usually on the hour but not always (GOLD's moved from 23:00:00 to
//! 23:00:07 on 21 December 2026 with no step between). Two interval starts
//! in one hour are read together, and warned about: unsupported if either
//! is, unknown if either is, else their steps together (a zero beside an
//! observed interval adds nothing).
//!
//! - **Observed** (one or more steps; two or more are warned about and
//!   their sum compared): the amount, `step × 10^baseLotsDecimals / 10^6`
//!   USDC per base unit, must equal `fundingAmountPerUnit` exactly.
//! - **Confirmed zero**: the overview's amount must be zero; any other is a
//!   false zero.
//! - **Unknown** and **unsupported** hours are listed with the reason and
//!   never compared or failed.
//! - An observed or zero hour before the overview's first point or after its
//!   last is listed as not compared; one inside that span with no point
//!   fails.
//!
//! The settlement mark (`settlementMarkPriceTicks × tickSize`) is compared
//! with the overview's `markPrice`, and with `/rates` the hour's rate
//! (`step / mark`, in percent rounded half away from zero to 10^-6) with
//! `fundingRatePercentage`. The recorded mark is the mark of the last stats
//! frame before the step, which is not always the one Phoenix settled at
//! (ORCA's 18:00 and 20:00 hours on 18 December 2026 differ by a tick), so a
//! differing mark or rate is counted and shown, never a failure: the amount
//! is what a position pays.
//!
//! A market is matched with the overview and `/rates` by its symbol exactly
//! as Phoenix spells it (`kBONK`), as its segments' market definition names
//! it, never by its folder (`KBONKUSDCP`, upper case by the naming rule);
//! its rows must name it so too.
//!
//! The check fails on a differing amount, a false zero, an observed or zero
//! hour missing inside the overview's span, two overview points for one
//! hour, a market with no funding rows or missing from the overview, no
//! hour compared for a market or in all, and, when a limit is given, a
//! market whose unknown hours are a larger share than it.

use super::archive::{Archive, FundingCoverage, Segments, Stream, funding_row};
use super::decimal::{Exact, round_div};
use super::{HourRow, Read, read_hours};
use crate::phoenix::funding::reading::outside_rows;
pub use crate::phoenix::funding::reading::{
    Reading, UnknownReason, hour_of, hour_reading, unknown_reason,
};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// One settled hour of `/v1/funding/overview`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledHour {
    /// The stamp as sent, Unix seconds.
    pub timestamp: i64,
    /// `fundingAmountPerUnit`, USDC per base unit, as sent.
    pub amount: String,
    /// `markPrice`, as sent.
    pub mark: String,
}

/// `/v1/funding/overview`: each market's settled hours, by Phoenix symbol.
#[derive(Clone, Debug, Default)]
pub struct Overview {
    pub markets: BTreeMap<String, Vec<SettledHour>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WirePoint {
    timestamp: i64,
    funding_amount_per_unit: String,
    mark_price: String,
}

#[derive(Deserialize)]
struct WireSeries {
    symbol: String,
    points: Vec<WirePoint>,
}

#[derive(Deserialize)]
struct WireOverview {
    series: Vec<WireSeries>,
}

/// `/v1/funding/overview`'s body. An amount that is not exact decimal text
/// fails the parse, naming the market and stamp.
pub fn parse_overview(text: &str) -> Result<Overview> {
    let wire: WireOverview =
        serde_json::from_str(text).context("the overview is not {\"series\": [...]} JSON")?;
    let mut overview = Overview::default();
    for series in wire.series {
        let mut hours = Vec::new();
        for point in series.points {
            if Exact::parse(&point.funding_amount_per_unit).is_none() {
                bail!(
                    "overview {} at {}: fundingAmountPerUnit {:?} is not a decimal",
                    series.symbol,
                    point.timestamp,
                    point.funding_amount_per_unit
                );
            }
            hours.push(SettledHour {
                timestamp: point.timestamp,
                amount: point.funding_amount_per_unit,
                mark: point.mark_price,
            });
        }
        overview
            .markets
            .entry(series.symbol)
            .or_default()
            .extend(hours);
    }
    Ok(overview)
}

/// One hour of `/v1/funding/{symbol}/rates`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HourRate {
    pub timestamp: i64,
    /// `fundingRatePercentage`, as sent.
    pub percent: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireRate {
    timestamp: i64,
    funding_rate_percentage: String,
}

#[derive(Deserialize)]
struct WireRates {
    symbol: String,
    rates: Vec<WireRate>,
}

/// `/v1/funding/{symbol}/rates`'s body: its symbol and hours.
pub fn parse_rates(text: &str) -> Result<(String, Vec<HourRate>)> {
    let wire: WireRates = serde_json::from_str(text)
        .context("the rates are not {\"symbol\": ..., \"rates\": [...]} JSON")?;
    let rates = wire
        .rates
        .into_iter()
        .map(|rate| HourRate {
            timestamp: rate.timestamp,
            percent: rate.funding_rate_percentage,
        })
        .collect();
    Ok((wire.symbol, rates))
}

/// The symbol part of a market folder: `SOLUSDCP` is `SOL`. A folder is
/// upper case by the naming rule, so this is not always Phoenix's spelling:
/// `KBONKUSDCP` gives `KBONK`, while Phoenix and the rows say `kBONK`
/// (the market definition in the segment header preserves that spelling).
pub fn symbol_of(market_dir: &str) -> &str {
    market_dir.strip_suffix("USDCP").unwrap_or(market_dir)
}

/// The market folder of a symbol or folder name, by the instrument naming
/// rule (the symbol uppercased): `SOL` and `SOLUSDCP` are both `SOLUSDCP`,
/// and `kBONK` is `KBONKUSDCP`.
pub fn market_dir_of(name: &str) -> String {
    let symbol = symbol_of(name);
    match monte_venues::phoenix::instrument_id_for(symbol, "USDC") {
        Ok(instrument) => match instrument.split_once('.') {
            Some((_, folder)) => folder.to_owned(),
            None => instrument,
        },
        Err(_) => format!("{symbol}USDCP"),
    }
}

/// A saved answer for the market `market` (its folder) whose Phoenix symbol
/// is `symbol`: `<dir>/<symbol>.json` (`kBONK.json`), or the file an older
/// build saved under the folder's upper case (`KBONK.json`) when only that
/// one is there.
pub fn saved_answer(dir: &Path, symbol: &str, market: &str) -> PathBuf {
    let exact = dir.join(format!("{symbol}.json"));
    let older = dir.join(format!("{}.json", symbol_of(market)));
    if !exact.exists() && older.exists() {
        older
    } else {
        exact
    }
}

/// What to check.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Only hours starting at or after this (Unix seconds).
    pub from: Option<i64>,
    /// Only hours starting before this (Unix seconds).
    pub to: Option<i64>,
    /// Fail a market whose unknown hours are a larger share of its hours
    /// read than this (0 to 1).
    pub max_unknown: Option<f64>,
}

/// One market's recorded rows.
#[derive(Clone, Debug)]
pub struct MarketRows {
    /// The market folder, such as `SOLUSDCP`.
    pub market: String,
    /// The market's symbol as Phoenix spells it (`kBONK`), each spelling
    /// its segments' headers name, once: one for a market recorded as it
    /// should be, none when no header names it.
    pub venue_symbols: Vec<String>,
    pub rows: Vec<HourRow>,
}

impl MarketRows {
    /// The market's funding rows in `archive`, from the segments `which`
    /// names, and the symbol their headers name.
    pub fn from_archive(archive: &Archive, market: &str, which: Segments) -> Result<Self> {
        let mut venue_symbols = Vec::new();
        let mut rows = Vec::new();
        let mut coverage = FundingCoverage::default();
        for (segment, symbol) in archive.live_segments(Stream::Funding, market, which)? {
            if !venue_symbols.contains(&symbol) {
                venue_symbols.push(symbol);
            }
            let mut read = segment.rows(funding_row)?;
            coverage.read(&segment, &mut read);
            rows.extend(read);
        }
        Ok(Self {
            market: market.to_owned(),
            venue_symbols,
            rows,
        })
    }

    /// The symbol the market's rows, the overview and `/rates` name it by:
    /// the first its headers name, or the folder's when none does.
    pub fn symbol(&self) -> &str {
        self.venue_symbols
            .first()
            .map_or_else(|| symbol_of(&self.market), String::as_str)
    }
}

/// The amount's verdict for an hour.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Outcome {
    /// Equal to the overview's.
    Ok,
    /// The observed amount is not the overview's.
    AmountDiffers,
    /// Read as a zero, settled at another amount.
    FalseZero,
    /// Observed or zero, inside the overview's span, with no point.
    MissingFromOverview,
    /// Observed or zero, before the overview's first point.
    BeforeOverview,
    /// Observed or zero, after the overview's last point.
    AfterOverview,
    /// Unknown or unsupported, or the market is not in the overview.
    NotCompared,
}

impl Outcome {
    pub fn fails(self) -> bool {
        matches!(
            self,
            Self::AmountDiffers | Self::FalseZero | Self::MissingFromOverview
        )
    }
}

/// A mark or rate comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Agreement {
    Equal,
    Differs,
    /// The step row has no settlement mark (stale or malformed frame).
    NoRecordedMark,
    /// Phoenix gave no value for the hour.
    NoPoint,
}

/// A recorded value beside Phoenix's.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Compared {
    pub recorded: Option<String>,
    pub phoenix: Option<String>,
    pub agreement: Agreement,
}

/// One market-hour.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HourLine {
    /// The hour's start, Unix seconds.
    pub hour: i64,
    pub reading: Reading,
    /// The recorded amount, USDC per base unit (observed and zero hours).
    pub recorded: Option<String>,
    /// The overview's amount for the hour, as sent.
    pub overview: Option<String>,
    pub outcome: Outcome,
    /// Single-step observed hours with an overview point.
    pub mark: Option<Compared>,
    /// Single-step observed hours, when `/rates` was given for the market.
    pub rate: Option<Compared>,
    pub warnings: Vec<String>,
}

/// A gap in a market's chain, with the hours that may have settled in it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct GapLine {
    pub total: i64,
    pub hours: Vec<i64>,
    /// The gap's total in USDC per base unit.
    pub recorded: String,
    /// The overview's amounts over the same hours, summed, when it has them
    /// all. For information: a gap's hours stay unknown.
    pub overview: Option<String>,
}

/// Counts for one market.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub hours: usize,
    pub compared: usize,
    pub observed_ok: usize,
    pub zero_ok: usize,
    pub amount_differs: usize,
    pub false_zero: usize,
    pub missing_from_overview: usize,
    pub before_overview: usize,
    pub after_overview: usize,
    pub unknown_inside_gap: usize,
    pub unknown_unnamed_step: usize,
    pub unknown_not_named: usize,
    pub unknown_no_joined_rows: usize,
    pub unknown_not_recorded: usize,
    pub unsupported: usize,
    pub several_steps: usize,
    pub mark_equal: usize,
    pub mark_differs: usize,
    pub mark_not_compared: usize,
    pub rate_equal: usize,
    pub rate_differs: usize,
    pub rate_not_compared: usize,
}

impl Counts {
    pub fn unknown(&self) -> usize {
        self.unknown_inside_gap
            + self.unknown_unnamed_step
            + self.unknown_not_named
            + self.unknown_no_joined_rows
            + self.unknown_not_recorded
    }
}

/// One market's result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MarketReport {
    pub market: String,
    pub symbol: String,
    pub rows: usize,
    /// The receive times of the market's first and last funding rows (Unix
    /// ns): the span its hours can be read in.
    pub recorded: Option<(i64, i64)>,
    pub hours: Vec<HourLine>,
    pub gaps: Vec<GapLine>,
    /// Steps no anchor names.
    pub unnamed: Vec<i64>,
    pub counts: Counts,
    /// What fails the check, one line each.
    pub problems: Vec<String>,
}

/// The whole check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Report {
    pub markets: Vec<MarketReport>,
    /// Problems not of one market.
    pub problems: Vec<String>,
}

impl Report {
    /// Every problem, the markets' prefixed with their symbol.
    pub fn all_problems(&self) -> Vec<String> {
        let mut all = self.problems.clone();
        for market in &self.markets {
            all.extend(
                market
                    .problems
                    .iter()
                    .map(|problem| format!("{}: {problem}", market.symbol)),
            );
        }
        all
    }

    pub fn passed(&self) -> bool {
        self.all_problems().is_empty()
    }
}

/// Check every market of `markets` against `overview`, and against the
/// `/rates` hours in `rates` (by Phoenix symbol) for the markets it has.
pub fn check(
    markets: &[MarketRows],
    overview: &Overview,
    rates: &BTreeMap<String, Vec<HourRate>>,
    options: &Options,
) -> Report {
    let markets: Vec<MarketReport> = markets
        .iter()
        .map(|market| {
            let symbol = market.symbol();
            check_market(
                market,
                overview.markets.get(symbol).map(Vec::as_slice),
                rates.get(symbol).map(Vec::as_slice),
                options,
            )
        })
        .collect();
    let mut problems = Vec::new();
    if markets.is_empty() {
        problems.push("no market to check".to_owned());
    } else if markets.iter().all(|market| market.counts.compared == 0) {
        problems.push("no hour compared in any market".to_owned());
    }
    Report { markets, problems }
}

/// Phoenix's points by hour, and the hours sent twice.
fn by_hour<T>(points: &[T], timestamp: impl Fn(&T) -> i64) -> (BTreeMap<i64, &T>, BTreeSet<i64>) {
    let mut hours = BTreeMap::new();
    let mut twice = BTreeSet::new();
    for point in points {
        let hour = hour_of(timestamp(point));
        if hours.insert(hour, point).is_some() {
            twice.insert(hour);
        }
    }
    (hours, twice)
}

fn check_market(
    market: &MarketRows,
    overview: Option<&[SettledHour]>,
    rates: Option<&[HourRate]>,
    options: &Options,
) -> MarketReport {
    let symbol = market.symbol().to_owned();
    let mut report = MarketReport {
        market: market.market.clone(),
        symbol: symbol.clone(),
        rows: market.rows.len(),
        recorded: None,
        hours: Vec::new(),
        gaps: Vec::new(),
        unnamed: Vec::new(),
        counts: Counts::default(),
        problems: Vec::new(),
    };
    if market.venue_symbols.len() > 1 {
        report.problems.push(format!(
            "the segments of {} name it {}",
            market.market,
            market.venue_symbols.join(" and ")
        ));
    }
    let rows = &market.rows;
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        report.problems.push("no funding rows".to_owned());
        return report;
    };
    if let Some(other) = rows.iter().find(|row| row.symbol != symbol) {
        report
            .problems
            .push(format!("a row of {} names {}", market.market, other.symbol));
    }
    let (first_ns, last_ns) = (
        rows.iter()
            .map(|row| row.received_ns)
            .min()
            .unwrap_or(first.received_ns),
        rows.iter()
            .map(|row| row.received_ns)
            .max()
            .unwrap_or(last.received_ns),
    );
    report.recorded = Some((first_ns, last_ns));
    let read = read_hours(rows);
    let in_window = |hour: i64| {
        options.from.is_none_or(|from| hour >= from) && options.to.is_none_or(|to| hour < to)
    };
    let settled = overview.map(|points| by_hour(points, |point| point.timestamp));
    if let Some((_, twice)) = &settled {
        for hour in twice.iter().filter(|hour| in_window(**hour)) {
            report.problems.push(format!(
                "the overview has two points for {}",
                show_hour(*hour)
            ));
        }
    }
    let rates = rates.map(|points| by_hour(points, |point| point.timestamp).0);
    // Interval starts by the hour they fall in: Phoenix's interval start is
    // usually on the hour, but not always (GOLD's moved from 23:00:00 to
    // 23:00:07 on 21 December 2026, with no step), and the overview has one
    // point for the hour.
    let mut groups: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for start in read.intervals.keys() {
        groups.entry(hour_of(*start)).or_default().push(*start);
    }
    let mut hours: BTreeSet<i64> = groups.keys().copied().collect();
    if let Some((points, _)) = &settled {
        hours.extend(
            points
                .keys()
                .filter(|hour| !outside_rows(**hour, first_ns, last_ns)),
        );
    }
    let not_recorded = not_recorded_hours(options, &hours, first_ns, last_ns);
    hours.extend(&not_recorded);
    let span = settled
        .as_ref()
        .and_then(|(points, _)| Some((*points.keys().next()?, *points.keys().next_back()?)));
    for hour in hours.into_iter().filter(|hour| in_window(*hour)) {
        let line = if not_recorded.contains(&hour) {
            HourLine {
                hour,
                reading: Reading::Unknown {
                    reason: UnknownReason::NotRecorded,
                },
                recorded: None,
                overview: settled
                    .as_ref()
                    .and_then(|(points, _)| points.get(&hour))
                    .map(|point| point.amount.clone()),
                outcome: Outcome::NotCompared,
                mark: None,
                rate: None,
                warnings: Vec::new(),
            }
        } else {
            hour_line(
                &read,
                rows,
                hour,
                groups.get(&hour).map(Vec::as_slice).unwrap_or_default(),
                settled.as_ref().map(|(points, _)| points),
                span,
                rates.as_ref(),
            )
        };
        count(&mut report.counts, &line);
        if line.outcome.fails() {
            report.problems.push(format!(
                "{} {}: recorded {} against the overview's {}",
                show_hour(hour),
                match line.outcome {
                    Outcome::FalseZero => "false zero",
                    Outcome::MissingFromOverview => "missing from the overview",
                    _ => "amount differs",
                },
                line.recorded.as_deref().unwrap_or("-"),
                line.overview.as_deref().unwrap_or("nothing")
            ));
        }
        report.hours.push(line);
    }
    let base_lots_decimals = first.base_lots_decimals;
    for gap in &read.gaps {
        let gap_hours: BTreeSet<i64> = gap.intervals.iter().map(|start| hour_of(*start)).collect();
        if !gap_hours.iter().any(|hour| in_window(*hour)) {
            continue;
        }
        let overview_total = settled.as_ref().and_then(|(points, _)| {
            gap_hours.iter().try_fold(Exact::new(0, 0), |sum, hour| {
                sum.checked_add(Exact::parse(&points.get(hour)?.amount)?)
            })
        });
        report.gaps.push(GapLine {
            total: gap.total,
            hours: gap_hours.into_iter().collect(),
            recorded: Exact::usdc_per_unit(i128::from(gap.total), base_lots_decimals).to_string(),
            overview: overview_total.map(|total| total.to_string()),
        });
    }
    report.unnamed = read.unnamed.clone();
    if overview.is_none() {
        report.problems.push("missing from the overview".to_owned());
    } else if report.counts.compared == 0 {
        report.problems.push("no hour compared".to_owned());
    }
    if let Some(limit) = options.max_unknown {
        let unknown = report.counts.unknown();
        if report.counts.hours > 0 && unknown as f64 > limit * report.counts.hours as f64 {
            report.problems.push(format!(
                "{unknown} of {} hours unknown, above the limit of {limit}",
                report.counts.hours
            ));
        }
    }
    report
}

/// The hours of a bounded window (`--from`, `--to`, or both) that no row
/// covers and nothing else lists: each one before the first row's receive
/// time or after the last. Hours the rows can be read in (after the first
/// row, at or before the last) are listed by their anchors and the
/// overview, as without a window. With neither bound, none: the recorded
/// span is the window.
fn not_recorded_hours(
    options: &Options,
    listed: &BTreeSet<i64>,
    first_ns: i64,
    last_ns: i64,
) -> BTreeSet<i64> {
    if options.from.is_none() && options.to.is_none() {
        return BTreeSet::new();
    }
    let from = options
        .from
        .map_or(hour_of(first_ns.div_euclid(NS)), |from| {
            hour_of(from + HOUR - 1)
        });
    let to = options.to.unwrap_or(hour_of(last_ns.div_euclid(NS)) + HOUR);
    let mut hours = BTreeSet::new();
    let mut hour = from;
    while hour < to {
        if !listed.contains(&hour) && outside_rows(hour, first_ns, last_ns) {
            hours.insert(hour);
        }
        hour += HOUR;
    }
    hours
}

/// The hour as `2026-12-22T06:00Z`.
pub fn show_hour(hour: i64) -> String {
    chrono::DateTime::from_timestamp(hour, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%MZ").to_string())
        .unwrap_or_else(|| hour.to_string())
}

fn hour_line(
    read: &Read,
    rows: &[HourRow],
    hour: i64,
    starts: &[i64],
    points: Option<&BTreeMap<i64, &SettledHour>>,
    span: Option<(i64, i64)>,
    rates: Option<&BTreeMap<i64, &HourRate>>,
) -> HourLine {
    let (reading, step_rows) = hour_reading(read, starts);
    let point = points.and_then(|points| points.get(&hour).copied());
    let mut line = HourLine {
        hour,
        reading: reading.clone(),
        recorded: None,
        overview: point.map(|point| point.amount.clone()),
        outcome: Outcome::NotCompared,
        mark: None,
        rate: None,
        warnings: Vec::new(),
    };
    if starts.len() > 1 {
        let shown: Vec<String> = starts
            .iter()
            .filter_map(|start| chrono::DateTime::from_timestamp(*start, 0))
            .map(|at| at.format("%H:%M:%S").to_string())
            .collect();
        line.warnings.push(format!(
            "{} interval starts in this hour ({}), read together",
            starts.len(),
            shown.join(", ")
        ));
    }
    let step_rows: Vec<&HourRow> = step_rows.iter().filter_map(|at| rows.get(*at)).collect();
    let recorded = match &reading {
        Reading::Observed { steps } => {
            let Some(row) = step_rows.first() else {
                line.warnings
                    .push("its step rows were not found".to_owned());
                return line;
            };
            if steps.len() > 1 {
                line.warnings.push(format!(
                    "{} steps in one hour (Phoenix settles once an hour); their sum is compared",
                    steps.len()
                ));
            }
            let total = steps.iter().map(|step| i128::from(*step)).sum::<i128>();
            Exact::usdc_per_unit(total, row.base_lots_decimals)
        }
        Reading::ConfirmedZero => Exact::new(0, 0),
        _ => return line,
    };
    line.recorded = Some(recorded.to_string());
    let Some((first, last)) = span else {
        return line;
    };
    line.outcome = match point {
        _ if hour < first => Outcome::BeforeOverview,
        _ if hour > last => Outcome::AfterOverview,
        None => Outcome::MissingFromOverview,
        Some(point) => match (Exact::parse(&point.amount), &reading) {
            (Some(amount), Reading::ConfirmedZero) if !amount.is_zero() => Outcome::FalseZero,
            (Some(amount), _) if amount == recorded => Outcome::Ok,
            _ => Outcome::AmountDiffers,
        },
    };
    if let ([row], Some(point)) = (step_rows.as_slice(), point) {
        line.mark = Some(compare_mark(row, point));
        if let Some(rates) = rates {
            line.rate = Some(compare_rate(row, rates.get(&hour).copied()));
        }
    }
    line
}

/// The settlement mark in ticks, as quote lots per base lot.
fn mark_quote_lots(row: &HourRow) -> Option<i128> {
    i128::from(row.settlement_mark_price_ticks?).checked_mul(i128::from(row.tick_size))
}

fn compare_mark(row: &HourRow, point: &SettledHour) -> Compared {
    let recorded =
        mark_quote_lots(row).map(|lots| Exact::usdc_per_unit(lots, row.base_lots_decimals));
    let phoenix = Exact::parse(&point.mark);
    Compared {
        recorded: recorded.map(|mark| mark.to_string()),
        phoenix: Some(point.mark.clone()),
        agreement: match (recorded, phoenix) {
            (None, _) => Agreement::NoRecordedMark,
            (Some(_), None) => Agreement::NoPoint,
            (Some(recorded), Some(phoenix)) if recorded == phoenix => Agreement::Equal,
            _ => Agreement::Differs,
        },
    }
}

/// The hour's rate in percent, to 10^-6: `step / mark × 100`.
fn rate_percent(row: &HourRow) -> Option<Exact> {
    let step = i128::from(row.step?);
    let scaled = step.checked_mul(100)?.checked_mul(1_000_000)?;
    Some(Exact::new(round_div(scaled, mark_quote_lots(row)?)?, -6))
}

fn compare_rate(row: &HourRow, rate: Option<&HourRate>) -> Compared {
    let recorded = rate_percent(row);
    Compared {
        recorded: recorded.map(|rate| rate.to_string()),
        phoenix: rate.map(|rate| rate.percent.clone()),
        agreement: match (recorded, rate.and_then(|rate| Exact::parse(&rate.percent))) {
            (None, _) => Agreement::NoRecordedMark,
            (Some(_), None) => Agreement::NoPoint,
            (Some(recorded), Some(phoenix)) if recorded == phoenix => Agreement::Equal,
            _ => Agreement::Differs,
        },
    }
}

fn count(counts: &mut Counts, line: &HourLine) {
    counts.hours += 1;
    match line.outcome {
        Outcome::Ok => match line.reading {
            Reading::ConfirmedZero => counts.zero_ok += 1,
            _ => counts.observed_ok += 1,
        },
        Outcome::AmountDiffers => counts.amount_differs += 1,
        Outcome::FalseZero => counts.false_zero += 1,
        Outcome::MissingFromOverview => counts.missing_from_overview += 1,
        Outcome::BeforeOverview => counts.before_overview += 1,
        Outcome::AfterOverview => counts.after_overview += 1,
        Outcome::NotCompared => {}
    }
    if matches!(
        line.outcome,
        Outcome::Ok | Outcome::AmountDiffers | Outcome::FalseZero
    ) {
        counts.compared += 1;
    }
    match line.reading {
        Reading::Observed { ref steps } if steps.len() > 1 => counts.several_steps += 1,
        Reading::Unknown { reason } => match reason {
            UnknownReason::InsideGap => counts.unknown_inside_gap += 1,
            UnknownReason::UnnamedStep => counts.unknown_unnamed_step += 1,
            UnknownReason::NotNamed => counts.unknown_not_named += 1,
            UnknownReason::NoJoinedRowsAcross => counts.unknown_no_joined_rows += 1,
            UnknownReason::NotRecorded => counts.unknown_not_recorded += 1,
        },
        Reading::Unsupported => counts.unsupported += 1,
        _ => {}
    }
    match line.mark.as_ref().map(|mark| mark.agreement) {
        Some(Agreement::Equal) => counts.mark_equal += 1,
        Some(Agreement::Differs) => counts.mark_differs += 1,
        Some(_) => counts.mark_not_compared += 1,
        None => {}
    }
    match line.rate.as_ref().map(|rate| rate.agreement) {
        Some(Agreement::Equal) => counts.rate_equal += 1,
        Some(Agreement::Differs) => counts.rate_differs += 1,
        Some(_) => counts.rate_not_compared += 1,
        None => {}
    }
}
