//! The funding check: every recorded hour against Phoenix's settled hours.

use super::archive::{Archive, Segments};
use super::decimal::{Exact, round_div};
use super::funding::{
    Agreement, HourRate, MarketRows, Options, Outcome, Overview, Reading, Report, SettledHour,
    UnknownReason, check, parse_overview, parse_rates,
};
use super::funding_report::{hour_line, render};
use super::{HourRow, RowKind};
use std::collections::BTreeMap;

const NS: i64 = 1_000_000_000;
/// 06:00, 07:00 and 08:00 UTC on 22 December 2026, Unix seconds.
pub(super) const SIX: i64 = 1_797_919_200;
pub(super) const SEVEN: i64 = SIX + 3_600;
pub(super) const EIGHT: i64 = SEVEN + 3_600;

fn row(kind: RowKind, at: i64, counter: i64) -> HourRow {
    HourRow {
        kind,
        received_ns: at * NS,
        slot: Some(484_000_000),
        symbol: "SOL".to_owned(),
        counter,
        previous: None,
        step: None,
        funding_start_interval: None,
        chain_continues: None,
        funding_interval_seconds: None,
        settlement_mark_price: None,
        settlement_mark_price_ticks: None,
        tick_size: 100,
        base_lots_decimals: 2,
    }
}

/// A seed from a stats frame; `continues` as `chainContinues`.
fn seed(at: i64, counter: i64, continues: bool) -> HourRow {
    HourRow {
        chain_continues: Some(continues),
        ..row(RowKind::SegmentSeed, at, counter)
    }
}

/// A step from `previous` to `counter`, settled at `ticks` (SOL's tick is
/// 0.01 USDC: 5,539 ticks is 55.39).
fn step(at: i64, previous: i64, counter: i64, ticks: Option<i64>) -> HourRow {
    HourRow {
        previous: Some(previous),
        step: Some(counter - previous),
        chain_continues: Some(true),
        settlement_mark_price_ticks: ticks,
        settlement_mark_price: ticks.map(|ticks| format!("{}", Exact::new(ticks.into(), -2))),
        ..row(RowKind::CumulativeStep, at, counter)
    }
}

fn anchor(at: i64, start: i64, counter: i64) -> HourRow {
    HourRow {
        slot: Some(0),
        funding_start_interval: Some(start),
        funding_interval_seconds: Some(3_600),
        ..row(RowKind::IntervalAnchor, at, counter)
    }
}

/// SOL across 06:00 and 07:00: +7 at 06:00 (settled at 55.39), nothing at 07:00, joined
/// socket rows throughout, an anchor naming each hour.
pub(super) fn two_hours() -> Vec<HourRow> {
    vec![
        seed(SIX - 600, 100, false),
        anchor(SIX - 590, SIX - 3_600, 100),
        step(SIX + 2, 100, 107, Some(5_539)),
        anchor(SIX + 10, SIX, 107),
        seed(SIX + 900, 107, true),
        anchor(SEVEN + 5, SEVEN, 107),
        seed(SEVEN + 900, 107, true),
    ]
}

pub(super) fn sol(rows: Vec<HourRow>) -> Vec<MarketRows> {
    vec![MarketRows {
        market: "SOLUSDCP".to_owned(),
        venue_symbols: vec!["SOL".to_owned()],
        rows,
    }]
}

fn settled(timestamp: i64, amount: &str, mark: &str) -> SettledHour {
    SettledHour {
        timestamp,
        amount: amount.to_owned(),
        mark: mark.to_owned(),
    }
}

/// Phoenix's overview for SOL over 05:00 to 08:00, stamped on the hour,
/// 06:00 settled at `six` and 07:00 at `seven`.
pub(super) fn overview(six: &str, seven: &str) -> Overview {
    let mut overview = Overview::default();
    overview.markets.insert(
        "SOL".to_owned(),
        vec![
            settled(SIX - 3_600, "0.000800000000", "55.300000000000"),
            settled(SIX, six, "55.390000000000"),
            settled(SEVEN, seven, "55.400000000000"),
            settled(EIGHT, "0.000700000000", "55.410000000000"),
        ],
    );
    overview
}

fn run(markets: &[MarketRows], overview: &Overview) -> Report {
    check(markets, overview, &BTreeMap::new(), &Options::default())
}

fn outcomes(report: &Report) -> Vec<(i64, Outcome)> {
    report.markets[0]
        .hours
        .iter()
        .map(|line| (line.hour, line.outcome))
        .collect()
}

/// The two hours read, observed and zero, and both equal Phoenix's: PASS.
/// The hour before 06:00 is named but no socket rows run across it: unknown,
/// listed, not compared.
#[test]
fn recorded_hours_equal_to_the_overview_pass() {
    let report = run(&sol(two_hours()), &overview("0.000700000000", "0"));
    assert_eq!(
        outcomes(&report),
        [
            (SIX - 3_600, Outcome::NotCompared),
            (SIX, Outcome::Ok),
            (SEVEN, Outcome::Ok)
        ]
    );
    let market = &report.markets[0];
    assert_eq!(
        market.hours[1].reading,
        Reading::Observed { steps: vec![7] }
    );
    assert_eq!(market.hours[1].recorded.as_deref(), Some("0.0007"));
    assert_eq!(market.hours[2].reading, Reading::ConfirmedZero);
    assert_eq!(
        (
            market.counts.compared,
            market.counts.observed_ok,
            market.counts.zero_ok
        ),
        (2, 1, 1)
    );
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// Phoenix stamps some hours 1 or 3 s after the hour: each is the hour it
/// falls in.
#[test]
fn an_overview_timestamp_past_the_hour_matches_its_hour() {
    let mut late = overview("0.000700000000", "0.000000000000");
    for point in late.markets.get_mut("SOL").unwrap() {
        point.timestamp += if point.timestamp == SIX { 1 } else { 3 };
    }
    let report = run(&sol(two_hours()), &late);
    assert_eq!(
        outcomes(&report)[1..],
        [(SIX, Outcome::Ok), (SEVEN, Outcome::Ok)]
    );
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// A recorded amount that is not Phoenix's fails, naming the hour.
#[test]
fn an_amount_that_differs_fails_naming_the_hour() {
    let report = run(&sol(two_hours()), &overview("0.000800000000", "0"));
    assert_eq!(outcomes(&report)[1], (SIX, Outcome::AmountDiffers));
    assert_eq!(
        report.all_problems(),
        [
            "SOL: 2026-12-22T06:00Z amount differs: recorded 0.0007 against the overview's 0.000800000000"
        ]
    );
}

/// A confirmed zero Phoenix settled at another amount is a false zero.
#[test]
fn a_false_zero_fails() {
    let report = run(
        &sol(two_hours()),
        &overview("0.000700000000", "-0.000100000000"),
    );
    assert_eq!(outcomes(&report)[2], (SEVEN, Outcome::FalseZero));
    assert_eq!(report.markets[0].counts.false_zero, 1);
    assert_eq!(
        report.all_problems(),
        ["SOL: 2026-12-22T07:00Z false zero: recorded 0 against the overview's -0.000100000000"]
    );
}

/// SOL with +7 at 06:00, then a restart across 07:00 (a gap of +9), an
/// anchor naming 07:00 after it, and joined rows across 08:00 that no
/// anchor names.
fn restart_across_seven() -> Vec<HourRow> {
    vec![
        seed(SIX - 600, 100, false),
        anchor(SIX - 590, SIX - 3_600, 100),
        step(SIX + 2, 100, 107, Some(5_539)),
        anchor(SIX + 10, SIX, 107),
        seed(SIX + 900, 107, true),
        seed(SEVEN + 30, 116, false),
        anchor(SEVEN + 31, SEVEN, 116),
        seed(SEVEN + 900, 116, true),
        seed(EIGHT + 900, 116, true),
    ]
}

/// Unknown hours are listed with their reason and never fail, whatever
/// Phoenix settled them at: one inside a gap (a restart across 07:00), and one
/// the overview has inside the recorded span that no anchor named.
#[test]
fn unknown_hours_are_listed_not_failed() {
    let rows = restart_across_seven();
    let report = run(&sol(rows), &overview("0.000700000000", "0.000900000000"));
    let market = &report.markets[0];
    let readings: Vec<_> = market
        .hours
        .iter()
        .map(|line| (line.hour, line.reading.clone(), line.outcome))
        .collect();
    let unknown = |reason| Reading::Unknown { reason };
    assert_eq!(
        readings,
        [
            (
                SIX - 3_600,
                unknown(UnknownReason::NoJoinedRowsAcross),
                Outcome::NotCompared
            ),
            (SIX, Reading::Observed { steps: vec![7] }, Outcome::Ok),
            (
                SEVEN,
                unknown(UnknownReason::InsideGap),
                Outcome::NotCompared
            ),
            (
                EIGHT,
                unknown(UnknownReason::NotNamed),
                Outcome::NotCompared
            ),
        ]
    );
    assert_eq!(market.hours[2].overview.as_deref(), Some("0.000900000000"));
    assert_eq!(market.gaps.len(), 1);
    assert_eq!(market.gaps[0].total, 9);
    assert_eq!(market.gaps[0].recorded, "0.0009");
    assert_eq!(market.gaps[0].overview.as_deref(), Some("0.0009"));
    assert_eq!(
        (
            market.counts.unknown_inside_gap,
            market.counts.unknown_not_named,
            market.counts.unknown_no_joined_rows
        ),
        (1, 1, 1)
    );
    assert!(report.passed(), "{:?}", report.all_problems());
    // With a limit on unknown hours, three of four fails.
    let limited = check(
        &sol(restart_across_seven()),
        &overview("0.000700000000", "0.000900000000"),
        &BTreeMap::new(),
        &Options {
            max_unknown: Some(0.5),
            ..Options::default()
        },
    );
    assert_eq!(
        limited.all_problems(),
        ["SOL: 3 of 4 hours unknown, above the limit of 0.5"]
    );
}

/// A step no anchor names leaves its hour unknown, and is listed.
#[test]
fn an_unnamed_step_is_listed_and_its_hour_unknown() {
    let rows = vec![
        seed(SIX - 600, 100, false),
        step(SIX + 2, 100, 107, Some(5_539)),
        seed(SIX + 900, 107, true),
    ];
    let report = run(&sol(rows), &overview("0.000700000000", "0"));
    let market = &report.markets[0];
    assert_eq!(market.unnamed, [7]);
    assert_eq!(
        market.hours[0].reading,
        Reading::Unknown {
            reason: UnknownReason::UnnamedStep
        }
    );
    assert_eq!(market.problems, ["no hour compared"]);
}

/// A market Phoenix's overview does not have fails, and so does a market
/// with no funding rows.
#[test]
fn a_market_missing_from_the_overview_fails() {
    let mut other = overview("0.000700000000", "0");
    let points = other.markets.remove("SOL").unwrap();
    other.markets.insert("BTC".to_owned(), points);
    let report = run(&sol(two_hours()), &other);
    assert_eq!(
        report.all_problems(),
        [
            "no hour compared in any market",
            "SOL: missing from the overview"
        ]
    );
    let empty = run(&sol(Vec::new()), &overview("0.000700000000", "0"));
    assert_eq!(
        empty.all_problems(),
        ["no hour compared in any market", "SOL: no funding rows"]
    );
}

/// Nothing compared fails: a market whose hours are all unknown, a check
/// of no market, and a window holding no hour.
#[test]
fn nothing_compared_fails() {
    let only_anchors = vec![anchor(SIX + 10, SIX, 107), anchor(SEVEN + 5, SEVEN, 107)];
    let report = run(&sol(only_anchors), &overview("0.000700000000", "0"));
    assert_eq!(
        report.all_problems(),
        ["no hour compared in any market", "SOL: no hour compared"]
    );
    assert_eq!(
        run(&[], &overview("0", "0")).all_problems(),
        ["no market to check"]
    );
    let late = check(
        &sol(two_hours()),
        &overview("0.000700000000", "0"),
        &BTreeMap::new(),
        &Options {
            from: Some(EIGHT),
            ..Options::default()
        },
    );
    assert!(late.markets[0].hours.is_empty());
    assert!(!late.passed());
}

/// `--from` and `--to` bound the hours compared, `--to` left out.
#[test]
fn the_window_bounds_the_hours_compared() {
    let window = |from, to| {
        let report = check(
            &sol(two_hours()),
            &overview("0.000700000000", "0"),
            &BTreeMap::new(),
            &Options {
                from,
                to,
                ..Options::default()
            },
        );
        outcomes(&report)
            .into_iter()
            .map(|(hour, _)| hour)
            .collect::<Vec<_>>()
    };
    assert_eq!(window(Some(SIX), Some(SEVEN)), [SIX]);
    assert_eq!(window(None, Some(SIX)), [SIX - 3_600]);
    assert_eq!(window(Some(SEVEN), None), [SEVEN]);
    assert_eq!(window(None, None), [SIX - 3_600, SIX, SEVEN]);
}

/// A market folder holding another market's rows fails: the rows were
/// copied into the wrong folder, or the folder named wrongly.
#[test]
fn a_row_naming_another_market_fails() {
    let mut rows = two_hours();
    rows[4].symbol = "BTC".to_owned();
    let report = run(&sol(rows), &overview("0.000700000000", "0"));
    assert_eq!(report.all_problems(), ["SOL: a row of SOLUSDCP names BTC"]);
}

/// An observed or zero hour inside the overview's span with no point
/// fails; before its first point or after its last it is listed, not
/// compared.
#[test]
fn hours_outside_the_overview_are_not_compared_and_a_hole_inside_it_fails() {
    let mut holed = overview("0.000700000000", "0");
    holed
        .markets
        .get_mut("SOL")
        .unwrap()
        .retain(|point| point.timestamp != SIX);
    let report = run(&sol(two_hours()), &holed);
    assert_eq!(outcomes(&report)[1], (SIX, Outcome::MissingFromOverview));
    assert_eq!(
        report.all_problems(),
        [
            "SOL: 2026-12-22T06:00Z missing from the overview: recorded 0.0007 against the overview's nothing"
        ]
    );
    let mut short = Overview::default();
    short.markets.insert(
        "SOL".to_owned(),
        vec![settled(SIX, "0.000700000000", "55.39")],
    );
    let mut rows = two_hours();
    rows.insert(0, anchor(SIX - 7_300, SIX - 7_200, 100));
    let report = run(&sol(rows), &short);
    let market = &report.markets[0];
    assert_eq!(market.hours.last().unwrap().outcome, Outcome::AfterOverview);
    assert_eq!(
        (market.counts.compared, market.counts.after_overview),
        (1, 1)
    );
    let mut later = Overview::default();
    later
        .markets
        .insert("SOL".to_owned(), vec![settled(SEVEN, "0", "55.4")]);
    let report = run(&sol(two_hours()), &later);
    assert_eq!(outcomes(&report)[1], (SIX, Outcome::BeforeOverview));
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// Two overview points in one hour are reported.
#[test]
fn two_overview_points_for_one_hour_fail() {
    let mut twice = overview("0.000700000000", "0");
    twice
        .markets
        .get_mut("SOL")
        .unwrap()
        .push(settled(SEVEN + 3, "0", "55.4"));
    let report = run(&sol(two_hours()), &twice);
    assert_eq!(
        report.all_problems(),
        ["SOL: the overview has two points for 2026-12-22T07:00Z"]
    );
}

/// A differing settlement mark (and the rate it gives) is counted and
/// shown, never a failure: the amount is what a position pays. The rate is
/// compared with `/rates` when given.
#[test]
fn a_differing_mark_or_rate_is_counted_not_failed() {
    let rates = |percent: &str| {
        BTreeMap::from([(
            "SOL".to_owned(),
            vec![HourRate {
                timestamp: SIX,
                percent: percent.to_owned(),
            }],
        )])
    };
    // 7 / 5,539 ticks of 100 quote lots, in percent: 0.001263766...
    let report = check(
        &sol(two_hours()),
        &overview("0.000700000000", "0"),
        &rates("0.001264"),
        &Options::default(),
    );
    let line = &report.markets[0].hours[1];
    let mark = line.mark.as_ref().unwrap();
    assert_eq!(mark.agreement, Agreement::Equal);
    assert_eq!(mark.recorded.as_deref(), Some("55.39"));
    let rate = line.rate.as_ref().unwrap();
    assert_eq!(
        (rate.recorded.as_deref(), rate.agreement),
        (Some("0.001264"), Agreement::Equal)
    );
    let mut moved = overview("0.000700000000", "0");
    moved.markets.get_mut("SOL").unwrap()[1].mark = "55.400000000000".to_owned();
    let report = check(
        &sol(two_hours()),
        &moved,
        &rates("0.001263"),
        &Options::default(),
    );
    let market = &report.markets[0];
    assert_eq!(
        (market.counts.mark_differs, market.counts.rate_differs),
        (1, 1)
    );
    assert_eq!(market.hours[1].outcome, Outcome::Ok);
    assert!(report.passed(), "{:?}", report.all_problems());
    assert_eq!(
        hour_line("SOL", &market.hours[1]),
        "2026-12-22T06:00Z SOL observed +7 = 0.0007 USDC/coin | overview 0.000700000000 \
         | mark 55.39 differs from 55.400000000000 | rate 0.001264% differs from 0.001263% | OK"
    );
    // No recorded mark (a stale frame): neither is compared.
    let mut rows = two_hours();
    rows[2] = step(SIX + 2, 100, 107, None);
    let report = check(
        &sol(rows),
        &overview("0.000700000000", "0"),
        &rates("0.001264"),
        &Options::default(),
    );
    let line = &report.markets[0].hours[1];
    assert_eq!(
        line.mark.as_ref().unwrap().agreement,
        Agreement::NoRecordedMark
    );
    assert_eq!(
        line.rate.as_ref().unwrap().agreement,
        Agreement::NoRecordedMark
    );
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// An interval start a few seconds past the hour (GOLD's moved from
/// 23:00:00 to 23:00:07 on 21 December 2026, with no step) is read in the
/// hour it falls in, together with the hour's own: one hour, one point.
#[test]
fn two_interval_starts_in_one_hour_are_read_together() {
    let mut rows = two_hours();
    rows.insert(5, anchor(SIX + 905, SIX + 7, 107));
    let report = run(&sol(rows), &overview("0.000700000000", "0"));
    assert_eq!(
        outcomes(&report),
        [
            (SIX - 3_600, Outcome::NotCompared),
            (SIX, Outcome::Ok),
            (SEVEN, Outcome::Ok)
        ]
    );
    let line = &report.markets[0].hours[1];
    assert_eq!(line.reading, Reading::Observed { steps: vec![7] });
    assert_eq!(
        line.warnings,
        ["2 interval starts in this hour (06:00:00, 06:00:07), read together"]
    );
    assert_eq!(line.mark.as_ref().unwrap().agreement, Agreement::Equal);
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// Two steps in one hour are warned about and their sum compared; no mark
/// is compared for them.
#[test]
fn several_steps_in_an_hour_compare_their_sum_with_a_warning() {
    let rows = vec![
        seed(SIX - 600, 100, false),
        step(SIX + 2, 100, 104, Some(5_539)),
        anchor(SIX + 3, SIX, 104),
        step(SIX + 4, 104, 107, Some(5_539)),
        anchor(SIX + 10, SIX, 107),
        seed(SIX + 900, 107, true),
    ];
    let report = run(&sol(rows), &overview("0.000700000000", "0"));
    let line = &report.markets[0].hours[0];
    assert_eq!(line.reading, Reading::Observed { steps: vec![4, 3] });
    assert_eq!(line.outcome, Outcome::Ok);
    assert!(line.mark.is_none());
    assert_eq!(line.warnings.len(), 1, "{:?}", line.warnings);
    assert_eq!(report.markets[0].counts.several_steps, 1);
}

/// A market whose base lot is 100 units (kBONK, `baseLotsDecimals` -2):
/// a step of 7 quote lots per base lot is 7 × 10^-8 USDC per unit, and its
/// mark 10^-6 × ticks × tick × 10^-2.
#[test]
fn step_to_amount_handles_negative_base_lot_decimals() {
    assert_eq!(
        Exact::usdc_per_unit(7, -2),
        Exact::parse("0.00000007").unwrap()
    );
    assert_eq!(Exact::usdc_per_unit(7, -2).to_string(), "0.00000007");
    assert_eq!(Exact::usdc_per_unit(-8, 1).to_string(), "-0.00008");
    assert_eq!(Exact::usdc_per_unit(56, 4).to_string(), "0.56");
    let bonk = |row: HourRow| HourRow {
        symbol: "kBONK".to_owned(),
        base_lots_decimals: -2,
        tick_size: 1,
        ..row
    };
    let rows: Vec<HourRow> = two_hours().into_iter().map(bonk).collect();
    let mut overview = Overview::default();
    overview.markets.insert(
        "kBONK".to_owned(),
        vec![
            settled(SIX, "0.000000070000", "0.000055390000"),
            settled(SEVEN, "0", "0.00005539"),
        ],
    );
    let markets = vec![MarketRows {
        market: "KBONKUSDCP".to_owned(),
        venue_symbols: vec!["kBONK".to_owned()],
        rows,
    }];
    let report = run(&markets, &overview);
    let line = &report.markets[0].hours[1];
    assert_eq!(line.recorded.as_deref(), Some("0.00000007"));
    assert_eq!(line.outcome, Outcome::Ok);
    assert_eq!(line.mark.as_ref().unwrap().agreement, Agreement::Equal);
    assert!(report.passed(), "{:?}", report.all_problems());
}

/// Decimal text is read exactly or refused; equal values are equal
/// whatever their trailing zeros; rounding is half away from zero.
#[test]
fn decimals_are_exact() {
    for refused in [
        "", "+1", "1e3", ".5", "5.", " 1", "1 ", "--1", "0x1", "1.2.3",
    ] {
        assert!(Exact::parse(refused).is_none(), "{refused:?}");
    }
    assert_eq!(Exact::parse("0.70"), Exact::parse("0.7"));
    assert_eq!(Exact::parse("-0"), Exact::parse("0.000"));
    assert_ne!(Exact::parse("0.07"), Exact::parse("0.7"));
    assert_ne!(Exact::parse("-0.7"), Exact::parse("0.7"));
    assert_eq!(Exact::parse("1200").unwrap().to_string(), "1200");
    assert_eq!(Exact::new(12, 2).to_string(), "1200");
    assert_eq!(
        Exact::parse("-0.000080000000").unwrap().to_string(),
        "-0.00008"
    );
    assert_eq!(
        Exact::parse("0.5")
            .unwrap()
            .checked_add(Exact::parse("-0.25").unwrap()),
        Exact::parse("0.25")
    );
    assert!(Exact::parse("99999999999999999999999999999999999999999").is_none());
    let cases = [
        ((1, 2), 1),
        ((-1, 2), -1),
        ((5, 4), 1),
        ((-7, 4), -2),
        ((1, -2), -1),
    ];
    for ((numerator, denominator), rounded) in cases {
        assert_eq!(round_div(numerator, denominator), Some(rounded));
    }
    assert_eq!(round_div(1, 0), None);
}

/// Phoenix's bodies parse, and an amount that is not decimal text is
/// refused, naming the market and hour.
#[test]
fn overview_and_rates_bodies_parse() {
    let body = r#"{"series":[{"marketId":1,"symbol":"SOL","points":[
        {"timestamp":1797919201,"fundingAmountPerUnit":"0.000700000000",
         "markPrice":"55.390000000000","fundingRate":"0.1"}]}]}"#;
    let overview = parse_overview(body).unwrap();
    assert_eq!(
        overview.markets["SOL"],
        [settled(1_797_919_201, "0.000700000000", "55.390000000000")]
    );
    let bad = body.replace("\"0.000700000000\"", "\"7e-4\"");
    let error = parse_overview(&bad).unwrap_err().to_string();
    assert!(error.contains("SOL at 1797919201"), "{error}");
    assert!(parse_overview("{\"points\":[]}").is_err());
    let (symbol, rates) = parse_rates(
        r#"{"marketId":1,"symbol":"SOL","rates":[{"timestamp":1797919200,"fundingRatePercentage":"0.001264"}]}"#,
    )
    .unwrap();
    assert_eq!(symbol, "SOL");
    assert_eq!(
        rates,
        [HourRate {
            timestamp: SIX,
            percent: "0.001264".to_owned()
        }]
    );
}

/// ORCA's recorded 19:00 segment of 18 December (a -8 step), read from an
/// archive folder, against the overview's settled hour: the amount and the
/// mark are Phoenix's, and the report says PASS.
#[test]
fn the_recorded_orca_1900_hour_passes_against_its_settled_hour() {
    let root = std::env::temp_dir().join(format!("phoenix_check_orca_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("phoenix/funding/ORCAUSDCP/2026/12/18");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("1797620100000000000_1797621000000000000.avro"),
        include_bytes!("../../../../../tests/fixtures/phoenix/funding/orca-1900-segment.avro"),
    )
    .unwrap();
    let archive = Archive::open(&root).unwrap();
    let markets =
        vec![MarketRows::from_archive(&archive, "ORCAUSDCP", Segments::Finalized).unwrap()];
    let settled_hour: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/phoenix/funding/settled-orca-1900.json"
    ))
    .unwrap();
    let point = &settled_hour["overview"]["ORCA"];
    let body = serde_json::json!({"series": [{"symbol": "ORCA", "points": [point]}]});
    let overview = parse_overview(&body.to_string()).unwrap();
    let report = run(&markets, &overview);
    let line = &report.markets[0].hours[0];
    assert_eq!(line.hour, 1_797_620_400);
    assert_eq!(line.reading, Reading::Observed { steps: vec![-8] });
    assert_eq!(line.recorded.as_deref(), Some("-0.00008"));
    assert_eq!(line.outcome, Outcome::Ok);
    assert_eq!(line.mark.as_ref().unwrap().agreement, Agreement::Equal);
    let text = render(&report);
    assert!(
        text.contains(
            "2026-12-18T19:00Z ORCA observed -8 = -0.00008 USDC/coin | overview -0.000080000000 \
             | mark 1.0016 = 1.001600000000 | OK"
        ),
        "{text}"
    );
    assert!(text.ends_with("PASS\n"), "{text}");
    let _ = std::fs::remove_dir_all(&root);
}

/// The text report ends with FAIL and the number of problems, each listed.
#[test]
fn the_report_lists_each_problem_and_ends_with_fail() {
    let report = run(&sol(two_hours()), &overview("0.000800000000", "0.0001"));
    let text = render(&report);
    assert!(
        text.contains("problem: SOL: 2026-12-22T06:00Z amount differs"),
        "{text}"
    );
    assert!(
        text.contains("problem: SOL: 2026-12-22T07:00Z false zero"),
        "{text}"
    );
    assert!(text.contains("| SOL "), "{text}");
    assert!(text.ends_with("FAIL (2 problems)\n"), "{text}");
}
