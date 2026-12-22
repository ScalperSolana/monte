//! The funding stream, on the frames and REST answers Phoenix sent across the
//! 09:00 UTC funding step of 2026-12-18.

use super::funding::{
    Anchor, AnchorCounters, AnchorPolicy, FUNDING_INTERVAL_SECONDS, Fetched, FundingRow,
    FundingTracker, RowKind, STALE_BEFORE_FRAME_NS, StatsEntry, StepSeen, http_fetch, parse_anchor,
    parse_counter, parse_stats, poll_anchors, price_ticks,
};
use super::parse::{WireFrame, parse_frame};
use super::stats_coverage::{Change, StatsCoverage, StatsState, backoff};
use super::tests::{
    Step, acks, book_frame, definition, market_rows, market_segments, phoenix_socket,
    publisher_sequences, record_field, rows, run_phoenix_with_views, sends, stats_ack, units,
};
use super::ws::{Channel, Subscriptions};
use crate::test_env::{capturing_nats, segment_definition, segment_files};
use apache_avro::types::Value;
use apache_avro::{Reader, Schema, Writer};
use monte_venues::phoenix::MarketDefinition;
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use tokio::time::Duration;

/// The `marketStatsV2` ack, then every `marketStatsV2` frame from 08:59:54 to
/// 09:00:04 UTC (SOL, BTC, ETH), each with its local receive time `w`, from
/// a live capture of `wss://perp-api.phoenix.trade/v1/ws`.
const BOUNDARY: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/boundary-0900.jsonl");
/// `GET /v1/view/exchange/market/{SOL,BTC}` at 08:59:53 and 09:00:06 UTC.
pub(super) const SOL_VIEW_BEFORE: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-SOL-0859.json");
pub(super) const SOL_VIEW_AFTER: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-SOL-0900.json");
pub(super) const BTC_VIEW_BEFORE: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-BTC-0859.json");
const BTC_VIEW_AFTER: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-BTC-0900.json");
/// Phoenix's settled 09:00 hour: `/v1/funding/overview` (the points stamped
/// 09:00) and `/v1/funding/{symbol}/rates`, fetched at 09:02 UTC.
const SETTLED: &str = include_str!("../../../../tests/fixtures/phoenix/funding/settled-0900.json");

/// ETH's 05:00 UTC step of 2026-12-19, on a socket of its own: the ack of a
/// `marketStatsV2` subscription for ETH alone, then every frame from
/// 04:59:54 to 05:00:04 UTC, each with its local receive time `w`.
const ETH_BOUNDARY: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/boundary-eth-0500.jsonl");
/// `GET /v1/view/exchange/market/ETH` at 04:59:53 and 05:00:06 UTC.
const ETH_VIEW_BEFORE: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-ETH-0459.json");
const ETH_VIEW_AFTER: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-ETH-0500.json");
/// Phoenix's settled 05:00 hour for ETH: the `/v1/funding/overview` point
/// stamped 05:00 and `/v1/funding/ETH/rates`, fetched at 05:02:30 UTC.
const ETH_SETTLED: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/settled-eth-0500.json");

/// ORCA's funding segment for 19:00-19:15 UTC on 2026-12-18, as the
/// recorder on the US datacenter host wrote it (a build from before step rows
/// stopped naming an interval): a seed, the 19:00 step of -8 and the anchor
/// naming 19:00.
const ORCA_SEGMENT_1900: &[u8] =
    include_bytes!("../../../../tests/fixtures/phoenix/funding/orca-1900-segment.avro");
/// Phoenix's settled 19:00 hour for ORCA: the `/v1/funding/overview` point
/// stamped 19:00, fetched at 20:05 UTC. No `/rates` was captured for it.
const ORCA_SETTLED_1900: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/settled-orca-1900.json");

const FUNDING_SCHEMA: &str = include_str!("../../schemas/phoenix_funding.avsc");

const MARKETS: [&str; 3] = ["SOL", "BTC", "ETH"];
/// The receive time of the first frame after the step.
const STEP_FRAME_NS: i64 = 1_797_584_402_095_070_879;
const SEGMENT: i64 = 1_797_583_500_000_000_000;
/// The receive time of ETH's first frame after its 05:00 step, and the
/// quarter-hour segment the 05:00 capture falls in.
const ETH_STEP_FRAME_NS: i64 = 1_797_656_402_329_568_715;
const ETH_SEGMENT: i64 = 1_797_656_400_000_000_000 - 900_000_000_000;

/// `(receive time, frame text)` of every line of the capture.
fn captured() -> Vec<(i64, String)> {
    captured_in(BOUNDARY)
}

fn captured_in(capture: &str) -> Vec<(i64, String)> {
    capture
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let line: JsonValue = serde_json::from_str(line).unwrap();
            (
                line["w"].as_i64().unwrap(),
                line["d"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

pub(super) fn stats_frames() -> Vec<(i64, String)> {
    stats_frames_in(BOUNDARY)
}

fn stats_frames_in(capture: &str) -> Vec<(i64, String)> {
    captured_in(capture)
        .into_iter()
        .filter(|(_, text)| matches!(parse_frame(text).unwrap(), WireFrame::Stats(_)))
        .collect()
}

fn entries(text: &str) -> Vec<(String, StatsEntry)> {
    let stats = parse_stats(text).unwrap();
    stats
        .stats
        .iter()
        .map(|wire| {
            (
                wire.symbol.to_string(),
                StatsEntry::read(wire, stats.slot, stats.slot_index).unwrap(),
            )
        })
        .collect()
}

fn trackers() -> Vec<FundingTracker> {
    MARKETS
        .iter()
        .map(|symbol| FundingTracker::new(symbol, units(symbol)))
        .collect()
}

/// Feed `frames` to one tracker per market; every row, by market.
fn play(
    trackers: &mut [FundingTracker],
    frames: &[(i64, String)],
    segment_of: impl Fn(i64) -> i64,
) -> Vec<(String, FundingRow)> {
    let mut out = Vec::new();
    for (received_ns, text) in frames {
        for (symbol, entry) in entries(text) {
            let at = MARKETS.iter().position(|name| *name == symbol).unwrap();
            for row in trackers[at]
                .on_stats(&entry, *received_ns, segment_of(*received_ns))
                .unwrap()
            {
                out.push((symbol.clone(), row));
            }
        }
    }
    out
}

fn of_kind(rows: &[(String, FundingRow)], kind: RowKind) -> Vec<&FundingRow> {
    rows.iter()
        .filter(|(_, row)| row.kind == kind)
        .map(|(_, row)| row)
        .collect()
}

/// `text` as an integer count of `10^-decimals`: `"0.560000000000"` at 12 is
/// 560,000,000,000 and `"-0.25"` at 2 is -25. Exact, no floats.
fn fixed(text: &str, decimals: u32) -> i128 {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    assert!(fraction.len() as u32 <= decimals, "{text}");
    let padded = format!("{fraction:0<width$}", width = decimals as usize);
    let magnitude =
        whole.parse::<i128>().unwrap() * 10i128.pow(decimals) + padded.parse::<i128>().unwrap_or(0);
    if negative { -magnitude } else { magnitude }
}

/// `numerator / denominator` rounded half away from zero. Phoenix's own
/// tie direction is unknown: no captured hour has landed on a tie.
fn round_div(numerator: i128, denominator: i128) -> i128 {
    assert_ne!(denominator, 0);
    let (numerator, denominator) = if denominator < 0 {
        (-numerator, -denominator)
    } else {
        (numerator, denominator)
    };
    let magnitude = (2 * numerator.abs() + denominator) / (2 * denominator);
    if numerator < 0 { -magnitude } else { magnitude }
}

/// Each market's counter steps exactly once, in the frame received 2.1 s
/// after 09:00, and the step row holds the mark of the frame before it.
#[test]
fn the_0900_step_is_one_row_per_market_with_the_mark_before_it() {
    let frames = stats_frames();
    assert_eq!(frames.len(), 11);
    let rows = play(&mut trackers(), &frames, |_| SEGMENT);
    // One seed per market, from the first frame, at the counter it showed.
    let seeds = of_kind(&rows, RowKind::SegmentSeed);
    let seeded: Vec<_> = seeds
        .iter()
        .map(|row| (row.symbol.as_str(), row.counter))
        .collect();
    assert_eq!(seeded, [("BTC", 93_645), ("ETH", -15_331), ("SOL", 54_014)]);
    let steps = of_kind(&rows, RowKind::CumulativeStep);
    assert_eq!(steps.len(), 3, "{steps:#?}");
    let expected = [
        ("BTC", 93_645, 93_701, 56, "44698.0", 44_698, "44704.0"),
        ("ETH", -15_331, -15_313, 18, "1433.2", 14_332, "1433.5"),
        ("SOL", 54_014, 54_021, 7, "55.39", 5_539, "55.4"),
    ];
    for (row, (symbol, before, after, step, mark, ticks, mark_after)) in steps.iter().zip(expected)
    {
        assert_eq!(row.symbol, symbol);
        assert_eq!(row.received_ns, STEP_FRAME_NS);
        assert_eq!(row.venue_ns, Some(1_797_584_401_000_000_000));
        assert_eq!(row.slot, Some(482_946_531));
        assert!(row.slot_index.is_some());
        assert_eq!(row.previous, Some(before));
        assert_eq!(row.counter, after);
        assert_eq!(row.step, Some(step));
        assert_eq!(row.settlement_mark_price.as_deref(), Some(mark));
        assert_eq!(row.settlement_mark_price_ticks, Some(ticks));
        assert!(row.settlement_mark_price_slot.is_some());
        assert_eq!(row.mark_price_after.as_deref(), Some(mark_after));
        assert_eq!(row.tick_size, 100);
    }
}

/// The step equals Phoenix's settled amount for the hour to the unit, the
/// mark before it is the overview's settlement mark, and the step over that
/// mark, as a percentage rounded to 6 decimals, is `/rates`.
#[test]
fn the_step_is_the_settled_hour() {
    let settled: JsonValue = serde_json::from_str(SETTLED).unwrap();
    let rows = play(&mut trackers(), &stats_frames(), |_| SEGMENT);
    for row in of_kind(&rows, RowKind::CumulativeStep) {
        assert_settled(row, &settled, 1_797_584_400);
    }
}

/// `row`'s step is the amount `settled` names for the hour that began at
/// `hour`, its mark is the hour's settlement mark, and the two give the
/// hour's rate: `/rates` to 6 decimals when `settled` has it, otherwise the
/// overview's own `fundingRate` (also percent) to 12.
fn assert_settled(row: &FundingRow, settled: &JsonValue, hour: i64) {
    let symbol = row.symbol.as_str();
    let overview = &settled["overview"][symbol];
    assert_eq!(overview["timestamp"], hour, "{symbol}");
    let step = i128::from(row.step.unwrap());
    // USDC per base unit at 12 decimals: step x 10^bld / 10^6.
    let per_unit = step * 10i128.pow(6 + row.base_lots_decimals as u32);
    assert_eq!(
        per_unit,
        fixed(overview["fundingAmountPerUnit"].as_str().unwrap(), 12),
        "{symbol}"
    );
    let ticks = i128::from(row.settlement_mark_price_ticks.unwrap());
    let mark = fixed(overview["markPrice"].as_str().unwrap(), 12);
    let tick = i128::from(row.tick_size);
    let tick_usdc_e12 = tick * 10i128.pow(12 - 6 + row.base_lots_decimals as u32);
    assert_eq!(ticks * tick_usdc_e12, mark, "{symbol} settlement mark");
    // Percent per hour: step / (ticks x tick) x 100, scaled to the decimals
    // of the published rate.
    let (published, decimals) = match settled["rates"].get(symbol) {
        Some(rates) => {
            assert_eq!(rates["timestamp"], hour, "{symbol}");
            (&rates["fundingRatePercentage"], 6)
        }
        None => (&overview["fundingRate"], 12),
    };
    let rate = round_div(step * 100 * 10i128.pow(decimals), ticks * tick);
    assert_eq!(
        rate,
        fixed(published.as_str().unwrap(), decimals),
        "{symbol} rate"
    );
}

/// The first frame a tracker sees writes a seed and never a step, even when
/// its counter is past the one before the connection.
#[test]
fn the_first_frame_after_connect_writes_no_step() {
    let frames = stats_frames();
    let from_step: Vec<_> = frames
        .into_iter()
        .filter(|(received_ns, _)| *received_ns >= STEP_FRAME_NS)
        .collect();
    let rows = play(&mut trackers(), &from_step, |_| SEGMENT);
    assert!(of_kind(&rows, RowKind::CumulativeStep).is_empty());
    let seeds = of_kind(&rows, RowKind::SegmentSeed);
    let seeded: Vec<_> = seeds
        .iter()
        .map(|row| (row.symbol.as_str(), row.counter))
        .collect();
    assert_eq!(seeded, [("BTC", 93_701), ("ETH", -15_313), ("SOL", 54_021)]);
}

/// A frame before the step that arrived over 5 s earlier is not the one
/// Phoenix settled at: the step is written with no settlement mark.
#[test]
fn a_stale_frame_before_the_step_nulls_the_mark() {
    let frames = stats_frames();
    let before = frames
        .iter()
        .rfind(|(received_ns, _)| *received_ns < STEP_FRAME_NS)
        .unwrap()
        .clone();
    let after = frames
        .iter()
        .find(|(received_ns, _)| *received_ns == STEP_FRAME_NS)
        .unwrap()
        .clone();
    for (gap, fresh) in [
        (STALE_BEFORE_FRAME_NS, true),
        (STALE_BEFORE_FRAME_NS + 1, false),
        (29_000_000_000, false),
    ] {
        let frames = [before.clone(), (before.0 + gap, after.1.clone())];
        let rows = play(&mut trackers(), &frames, |_| SEGMENT);
        let steps = of_kind(&rows, RowKind::CumulativeStep);
        assert_eq!(steps.len(), 3, "the counter is still written");
        for row in steps {
            assert!(row.step.is_some());
            assert_eq!(row.settlement_mark_price.is_some(), fresh, "gap {gap}");
            assert_eq!(row.settlement_mark_price_ticks.is_some(), fresh);
            assert_eq!(row.settlement_mark_price_slot.is_some(), fresh);
        }
    }
}

/// A mark off the market's tick nulls only the mark fields.
#[test]
fn a_mark_off_the_tick_nulls_only_the_mark() {
    let frames = stats_frames();
    let before = frames
        .iter()
        .rfind(|(received_ns, _)| *received_ns < STEP_FRAME_NS)
        .unwrap();
    let after = frames
        .iter()
        .find(|(received_ns, _)| *received_ns == STEP_FRAME_NS)
        .unwrap()
        .clone();
    let off_tick = (
        before.0,
        before
            .1
            .replace(r#""markPrice":55.39,"#, r#""markPrice":55.395,"#),
    );
    assert_ne!(off_tick.1, before.1);
    let rows = play(&mut trackers(), &[off_tick, after], |_| SEGMENT);
    let steps = of_kind(&rows, RowKind::CumulativeStep);
    let sol = steps.iter().find(|row| row.symbol == "SOL").unwrap();
    assert_eq!(sol.step, Some(7));
    assert_eq!(sol.settlement_mark_price, None);
    assert_eq!(sol.settlement_mark_price_ticks, None);
    assert_eq!(sol.settlement_mark_price_slot, None);
    let btc = steps.iter().find(|row| row.symbol == "BTC").unwrap();
    assert_eq!(btc.settlement_mark_price_ticks, Some(44_698));
    assert_eq!(price_ticks("0.9555", units("ORCA")), Some(9_555));
    assert_eq!(price_ticks("0.95555", units("ORCA")), None);
    assert_eq!(price_ticks("0", units("SOL")), None);
    assert_eq!(price_ticks("-55.39", units("SOL")), None);
}

/// The counter is decimal-integer text, read with `i64::from_str`; anything
/// else is refused, and so is a frame carrying it.
#[test]
fn a_counter_that_is_not_an_integer_is_refused() {
    assert_eq!(parse_counter(r#""54014""#).unwrap(), 54_014);
    assert_eq!(parse_counter(r#""-15331""#).unwrap(), -15_331);
    assert_eq!(parse_counter("93645").unwrap(), 93_645);
    assert_eq!(
        parse_counter(r#""-9223372036854775808""#).unwrap(),
        i64::MIN
    );
    for bad in [
        r#""54014.0""#,
        "54014.5",
        r#""5.4e4""#,
        "5.4e4",
        r#""+5""#,
        r#""""#,
        r#""-""#,
        r#"" 5""#,
        r#""5 ""#,
        r#""0x10""#,
        r#""9223372036854775808""#,
        "null",
        "true",
    ] {
        assert!(parse_counter(bad).is_err(), "{bad}");
    }
    let (_, frame) = stats_frames().remove(0);
    let fractional = frame.replace(r#""54014""#, r#""54014.5""#);
    assert_ne!(fractional, frame);
    let stats = parse_stats(&fractional).unwrap();
    let sol = stats
        .stats
        .iter()
        .find(|wire| &*wire.symbol == "SOL")
        .unwrap();
    assert!(StatsEntry::read(sol, stats.slot, stats.slot_index).is_err());
    let missing = frame.replace(r#""cumulativeFundingQuoteLotsPerBaseLot":"54014","#, "");
    let stats = parse_stats(&missing).unwrap();
    let sol = stats
        .stats
        .iter()
        .find(|wire| &*wire.symbol == "SOL")
        .unwrap();
    assert!(StatsEntry::read(sol, stats.slot, stats.slot_index).is_err());
}

/// A step whose subtraction overflows is refused, and the next frame writes
/// no step but a seed of its own counter.
#[test]
fn an_overflowing_step_is_refused_and_breaks_the_chain() {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let (_, frame) = stats_frames().remove(0);
    let (_, mut entry) = entries(&frame)
        .into_iter()
        .find(|(symbol, _)| symbol == "SOL")
        .unwrap();
    // Each entry as a later frame's, one slot on.
    entry.counter = i64::MIN;
    tracker.on_stats(&entry, 1, SEGMENT).unwrap();
    entry.counter = 1;
    entry.slot = entry.slot.map(|slot| slot + 1);
    assert!(tracker.on_stats(&entry, 2, SEGMENT).is_err());
    entry.counter = 2;
    entry.slot = entry.slot.map(|slot| slot + 1);
    let rows = tracker.on_stats(&entry, 3, SEGMENT).unwrap();
    let read: Vec<_> = rows.iter().map(|row| (row.kind, row.counter)).collect();
    assert_eq!(read, [(RowKind::SegmentSeed, 2)]);
}

/// Every segment opens with a seed. When the step frame is a segment's
/// first, the seed holds the counter the segment began with and the step
/// row follows it, so consecutive rows still show the step as a step.
#[test]
fn each_segment_opens_with_a_seed_of_the_count_it_began_with() {
    let segment_of = |received_ns: i64| {
        if received_ns < STEP_FRAME_NS {
            SEGMENT
        } else {
            SEGMENT + 900_000_000_000
        }
    };
    let rows = play(&mut trackers(), &stats_frames(), segment_of);
    let sol: Vec<_> = rows
        .iter()
        .filter(|(symbol, _)| symbol == "SOL")
        .map(|(_, row)| (row.kind, row.counter, row.received_ns >= STEP_FRAME_NS))
        .collect();
    assert_eq!(
        sol,
        [
            (RowKind::SegmentSeed, 54_014, false),
            (RowKind::SegmentSeed, 54_014, true),
            (RowKind::CumulativeStep, 54_021, true),
        ]
    );
}

/// The market view names the interval start: it moved by exactly 3,600 s
/// with the step, and its counter is the step frame's.
#[test]
fn the_anchor_names_the_interval_the_step_settled() {
    let read = |body: &str, symbol| parse_anchor(body.as_bytes(), symbol).unwrap();
    let sol_before = read(SOL_VIEW_BEFORE, "SOL");
    let sol_after = read(SOL_VIEW_AFTER, "SOL");
    assert_eq!(
        sol_before,
        Anchor {
            symbol: "SOL".to_owned(),
            slot: 482_946_493,
            slot_index: 231,
            funding_start_interval: 1_797_580_800,
            counter: 54_014,
            funding_interval_seconds: Some(3_600),
            funding_period_seconds: Some(28_800),
            max_funding_rate_per_interval: Some(1_305),
        }
    );
    assert_eq!(
        sol_after.funding_start_interval - sol_before.funding_start_interval,
        3_600
    );
    assert_eq!(sol_after.funding_start_interval, 1_797_584_400);
    assert_eq!(sol_after.counter, 54_021);
    let btc_before = read(BTC_VIEW_BEFORE, "BTC");
    let btc_after = read(BTC_VIEW_AFTER, "BTC");
    assert_eq!((btc_before.counter, btc_after.counter), (93_645, 93_701));
    assert_eq!(
        btc_after.funding_start_interval - btc_before.funding_start_interval,
        3_600
    );
    // The wrong market, or a counter that is not an integer, is refused.
    assert!(parse_anchor(SOL_VIEW_AFTER.as_bytes(), "BTC").is_err());
    let fractional = SOL_VIEW_AFTER.replace(
        r#""cumulativeFundingRate":"54021""#,
        r#""cumulativeFundingRate":"54021.0""#,
    );
    assert_ne!(fractional, SOL_VIEW_AFTER);
    assert!(parse_anchor(fractional.as_bytes(), "SOL").is_err());
    assert!(parse_anchor(b"<html>", "SOL").is_err());

    // An anchor row carries the snapshot; later rows carry its interval.
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = tracker.on_anchor(sol_after.clone(), 10, SEGMENT);
    assert_eq!(rows.len(), 1, "no counter from the socket yet: no seed");
    assert_eq!(rows[0].kind, RowKind::IntervalAnchor);
    assert_eq!(rows[0].funding_start_interval, Some(1_797_584_400));
    assert_eq!(
        (rows[0].slot, rows[0].slot_index),
        (Some(482_946_552), Some(251))
    );
    assert_eq!(rows[0].counter, 54_021);
    assert_eq!(rows[0].max_funding_rate_per_interval, Some(1_305));
    let (_, frame) = stats_frames().pop().unwrap();
    let (_, entry) = entries(&frame)
        .into_iter()
        .find(|(symbol, _)| symbol == "SOL")
        .unwrap();
    let rows = tracker.on_stats(&entry, 20, SEGMENT).unwrap();
    assert_eq!(rows[0].kind, RowKind::SegmentSeed);
    assert_eq!(rows[0].funding_start_interval, Some(1_797_584_400));
    assert_eq!(rows[0].funding_interval_seconds, Some(3_600));
}

/// ETH's 05:00 step on 2026-12-19, its counter below zero: one seed, then
/// one step of 19 in the frame received 2.3 s after 05:00, holding the mark
/// of the frame before it, and the step is Phoenix's settled hour.
#[test]
fn the_eth_0500_step_is_one_row_with_the_settled_amount() {
    let frames = stats_frames_in(ETH_BOUNDARY);
    assert_eq!(frames.len(), 11);
    let rows = play(&mut trackers(), &frames, |_| ETH_SEGMENT);
    let seeds = of_kind(&rows, RowKind::SegmentSeed);
    let seeded: Vec<_> = seeds
        .iter()
        .map(|row| (row.symbol.as_str(), row.counter))
        .collect();
    assert_eq!(seeded, [("ETH", -14_960)]);
    let steps = of_kind(&rows, RowKind::CumulativeStep);
    assert_eq!(steps.len(), 1, "{steps:#?}");
    let step = steps[0];
    assert_eq!(step.symbol, "ETH");
    assert_eq!(step.received_ns, ETH_STEP_FRAME_NS);
    assert_eq!(step.venue_ns, Some(1_797_656_400_000_000_000));
    assert_eq!((step.slot, step.slot_index), (Some(483_277_924), Some(264)));
    assert_eq!(step.previous, Some(-14_960));
    assert_eq!(step.counter, -14_941);
    assert_eq!(step.step, Some(19));
    // The frame before the step came 1.0 s earlier, inside the 5 s limit.
    assert_eq!(step.settlement_mark_price.as_deref(), Some("1556.1"));
    assert_eq!(step.settlement_mark_price_ticks, Some(15_561));
    assert!(step.settlement_mark_price_slot.is_some());
    assert_eq!(step.mark_price_after.as_deref(), Some("1556.1"));
    assert_eq!((step.tick_size, step.base_lots_decimals), (100, 3));
    let settled: JsonValue = serde_json::from_str(ETH_SETTLED).unwrap();
    assert_settled(step, &settled, 1_797_656_400);
}

/// ETH's market view before and after 05:00: the interval start moved by
/// exactly 3,600 s, and each view's counter is the one the socket showed
/// on its side of the step.
#[test]
fn the_eth_anchor_names_the_0500_interval() {
    let before = parse_anchor(ETH_VIEW_BEFORE.as_bytes(), "ETH").unwrap();
    let after = parse_anchor(ETH_VIEW_AFTER.as_bytes(), "ETH").unwrap();
    assert_eq!(
        before,
        Anchor {
            symbol: "ETH".to_owned(),
            slot: 483_277_887,
            slot_index: 299,
            funding_start_interval: 1_797_652_800,
            counter: -14_960,
            funding_interval_seconds: Some(3_600),
            funding_period_seconds: Some(28_800),
            max_funding_rate_per_interval: Some(3_555),
        }
    );
    assert_eq!(after.funding_start_interval, 1_797_656_400);
    assert_eq!(
        after.funding_start_interval - before.funding_start_interval,
        3_600
    );
    assert_eq!(after.counter, -14_941);
    // The step frame's slot lies between the two views'.
    assert!(before.slot < 483_277_924 && 483_277_924 <= after.slot);
    assert!(parse_anchor(ETH_VIEW_AFTER.as_bytes(), "SOL").is_err());

    // The anchor after the step labels the step row's counter.
    let mut tracker = FundingTracker::new("ETH", units("ETH"));
    let frames = stats_frames_in(ETH_BOUNDARY);
    for (received_ns, text) in &frames {
        for (_, entry) in entries(text) {
            tracker.on_stats(&entry, *received_ns, ETH_SEGMENT).unwrap();
        }
    }
    let rows = tracker.on_anchor(after, 1_797_656_406_441_423_979, ETH_SEGMENT);
    let anchor = rows
        .iter()
        .find(|row| row.kind == RowKind::IntervalAnchor)
        .unwrap();
    assert_eq!(anchor.counter, -14_941);
    assert_eq!(anchor.funding_start_interval, Some(1_797_656_400));
    assert_eq!(anchor.max_funding_rate_per_interval, Some(3_555));
}

/// A funding row read back from Avro.
pub(super) fn row_from_avro(value: &Value) -> FundingRow {
    let field = |name| match record_field(value, name) {
        Value::Union(_, inner) => (**inner).clone(),
        other => other.clone(),
    };
    let long = |name| match field(name) {
        Value::Long(value) => Some(value),
        Value::Null => None,
        other => panic!("{name}: {other:?}"),
    };
    let int = |name| match field(name) {
        Value::Int(value) => Some(value),
        Value::Null => None,
        other => panic!("{name}: {other:?}"),
    };
    let text = |name| match field(name) {
        Value::String(value) => Some(value),
        Value::Null => None,
        other => panic!("{name}: {other:?}"),
    };
    FundingRow {
        kind: match field("rowKind") {
            Value::Enum(1, _) => RowKind::SegmentSeed,
            Value::Enum(2, _) => RowKind::CumulativeStep,
            Value::Enum(3, _) => RowKind::IntervalAnchor,
            other => panic!("rowKind {other:?}"),
        },
        received_ns: long("receivedTimestampNs").unwrap(),
        venue_ns: long("venueTimestampNs"),
        slot: long("slot"),
        slot_index: int("slotIndex"),
        symbol: text("symbol").unwrap(),
        counter: long("cumulativeFundingQuoteLotsPerBaseLot").unwrap(),
        previous: long("previousCumulative"),
        step: long("stepQuoteLotsPerBaseLot"),
        funding_start_interval: long("fundingStartIntervalTimestamp"),
        settlement_mark_price: text("settlementMarkPrice"),
        settlement_mark_price_ticks: long("settlementMarkPriceTicks"),
        settlement_mark_price_slot: long("settlementMarkPriceSlot"),
        mark_price_after: text("markPriceAfter"),
        oracle_price: text("oraclePrice"),
        tick_size: long("tickSize").unwrap(),
        base_lots_decimals: int("baseLotsDecimals").unwrap(),
        funding_interval_seconds: int("fundingIntervalSeconds"),
        funding_period_seconds: int("fundingPeriodSeconds"),
        max_funding_rate_per_interval: long("maxFundingRatePerInterval"),
        chain_continues: match field("chainContinues") {
            Value::Boolean(value) => Some(value),
            Value::Null => None,
            other => panic!("chainContinues: {other:?}"),
        },
    }
}

/// The rows of a recorded funding segment, read with today's schema.
fn segment_rows(bytes: &[u8]) -> Vec<FundingRow> {
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    Reader::with_schema(&schema, bytes)
        .unwrap()
        .map(|value| row_from_avro(&value.unwrap()))
        .collect()
}

/// A settled negative hour from a live recording: ORCA's 19:00 step on
/// 2026-12-18 is -8 quote lots per base lot (a short pays), Phoenix's
/// overview settled -0.00008 USDC per ORCA at a mark of 1.0016, and the
/// recorded settlement mark is that mark. Its rate is the overview's
/// `fundingRate` to 12 decimals, rounded half away from zero. (ORCA's 18:00
/// and 20:00 steps also equal the overview's amounts, -7 and -2, but their
/// recorded marks are not its mark: 0.9872 against 0.9863, and 0.9977
/// against 0.9978.)
#[test]
fn the_orca_1900_negative_step_is_the_settled_hour() {
    let rows = segment_rows(ORCA_SEGMENT_1900);
    let read: Vec<_> = rows.iter().map(|row| (row.kind, row.counter)).collect();
    assert_eq!(
        read,
        [
            (RowKind::SegmentSeed, -11_012),
            (RowKind::CumulativeStep, -11_020),
            (RowKind::IntervalAnchor, -11_020),
        ]
    );
    let step = &rows[1];
    assert_eq!(step.step, Some(-8));
    assert_eq!(step.previous, Some(-11_012));
    assert_eq!((step.tick_size, step.base_lots_decimals), (10, 1));
    assert_eq!(step.settlement_mark_price.as_deref(), Some("1.0016"));
    assert_eq!(rows[2].funding_start_interval, Some(1_797_620_400));
    let settled: JsonValue = serde_json::from_str(ORCA_SETTLED_1900).unwrap();
    assert_settled(step, &settled, 1_797_620_400);
}

/// Decimal text keeps its sign: `-0.25` is -25 hundredths, not +25.
#[test]
fn fixed_keeps_the_sign() {
    assert_eq!(fixed("-0.25", 2), -25);
    assert_eq!(fixed("-1.25", 2), -125);
    assert_eq!(fixed("1.25", 2), 125);
    assert_eq!(fixed("-0.000007", 12), -7_000_000);
    assert_eq!(fixed("-0.000080000000", 12), -80_000_000);
    assert_eq!(fixed("12", 2), 1_200);
    assert_eq!(fixed("-12", 2), -1_200);
    assert_eq!(fixed("0.5", 1), 5);
}

/// Rounding is half away from zero for both signs, at ties and away from
/// them, whatever the denominator's sign. Phoenix's tie direction is not
/// known (no captured hour landed on a tie), so this is the helper's own
/// convention.
#[test]
fn round_div_rounds_half_away_from_zero() {
    let cases = [
        ((1, 2), 1),
        ((-1, 2), -1),
        ((3, 2), 2),
        ((-3, 2), -2),
        ((5, 4), 1),
        ((-5, 4), -1),
        ((7, 4), 2),
        ((-7, 4), -2),
        ((1, -2), -1),
        ((-3, -2), 2),
        ((0, 7), 0),
    ];
    for ((numerator, denominator), rounded) in cases {
        assert_eq!(
            round_div(numerator, denominator),
            rounded,
            "{numerator}/{denominator}"
        );
    }
}

/// The `marketStatsV2` ack names its markets as a set, in any order; it
/// answers the one subscribe for all of them. One naming some of them
/// covers those, and the others are missing; a refusal, or one naming none
/// of them, covers none. Nothing about it is ever an error.
#[test]
fn the_stats_ack_names_its_markets_as_a_set() {
    let symbols: Vec<String> = MARKETS.iter().map(|symbol| (*symbol).to_owned()).collect();
    let all = || vec!["BTC".to_owned(), "ETH".to_owned(), "SOL".to_owned()];
    let now = tokio::time::Instant::now();
    let stats_only = || StatsCoverage::sent(&symbols, now);
    let captured_ack = captured().remove(0).1;
    let mut pending = stats_only();
    assert_eq!(
        pending.on_ack(&ack_of(&captured_ack), now),
        [Change::Covered {
            symbols: all(),
            how: "acked"
        }]
    );
    assert!(MARKETS.iter().all(|symbol| pending.is_covered(symbol)));
    assert_eq!(
        pending.on_ack(&ack_of(&captured_ack), now),
        [Change::Noted(
            "a second marketStatsV2 ack for BTC,ETH,SOL".to_owned()
        )],
        "acked twice: noted, not an error"
    );

    let reordered = stats_ack(&["ETH", "SOL", "BTC"]);
    assert_eq!(
        stats_only().on_ack(&ack_of(&reordered), now),
        [Change::Covered {
            symbols: all(),
            how: "acked"
        }]
    );

    // Some of the markets: those are covered, the other is missing.
    let partial = stats_ack(&["SOL", "BTC"]);
    let mut pending = stats_only();
    assert_eq!(
        pending.on_ack(&ack_of(&partial), now),
        [
            Change::Uncovered {
                symbols: vec!["ETH".to_owned()],
                state: StatsState::Missing,
                reason: "marketStatsV2 acked for BTC,SOL only".to_owned(),
                retry_in: backoff(0),
            },
            Change::Covered {
                symbols: vec!["BTC".to_owned(), "SOL".to_owned()],
                how: "acked"
            }
        ]
    );
    assert_eq!(pending.state("ETH"), Some(StatsState::Missing));

    // A market not recorded is noted; the others are covered.
    assert_eq!(
        stats_only().on_ack(&ack_of(&stats_ack(&["SOL", "BTC", "ETH", "ORCA"])), now),
        [
            Change::Noted("a marketStatsV2 ack naming ORCA, which are not recorded".to_owned()),
            Change::Covered {
                symbols: all(),
                how: "acked"
            }
        ]
    );
    // No markets, or a refusal: none covered.
    for (text, state, why) in [
        (stats_ack(&[]), StatsState::Missing, "none of the markets"),
        (
            // `unsubscribed` answers an unsubscribe: noted, not a refusal
            // (see silence_tests).
            captured_ack.replace(r#""status":"subscribed""#, r#""status":"rejected""#),
            StatsState::Refused,
            "rejected",
        ),
    ] {
        let mut pending = stats_only();
        let changes = pending.on_ack(&ack_of(&text), now);
        let [
            Change::Uncovered {
                symbols: uncovered,
                state: got,
                reason,
                ..
            },
        ] = &changes[..]
        else {
            panic!("{text}: {changes:?}")
        };
        assert_eq!((uncovered.len(), *got), (3, state), "{text}");
        assert!(reason.contains(why), "{reason}");
        assert!(!pending.any_covered());
        assert_eq!(pending.none_covered_for(now), Some(Duration::ZERO));
    }
    assert_eq!(
        Channel::stats_subscribe_message(&symbols),
        r#"{"subscription":{"channel":"marketStatsV2","symbols":["SOL","BTC","ETH"]},"type":"subscribe"}"#
    );
}

/// A frame's text as a `subscriptionStatus` ack.
pub(super) fn ack_of(text: &str) -> super::parse::WireAck<'static> {
    let text: &'static str = Box::leak(text.to_owned().into_boxed_str());
    let WireFrame::Ack(ack) = parse_frame(text).unwrap() else {
        panic!("not an ack: {text}")
    };
    ack
}

/// Only the book and trades acks have a deadline that stops the recorder; a
/// missing `marketStatsV2` ack is given up on once, leaving its markets
/// uncovered, and an ack after that still covers them.
#[tokio::test(start_paused = true)]
async fn only_book_and_trades_acks_are_due() {
    let symbols = vec!["SOL".to_owned()];
    let pending = Subscriptions::sent(vec![
        (Channel::L2Book, "SOL".to_owned()),
        (Channel::Trades, "SOL".to_owned()),
    ]);
    tokio::time::advance(super::ws::HANDSHAKE_TIMEOUT + Duration::from_millis(1)).await;
    let error = pending.check_deadline().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("l2Book SOL subscription not acked"),
        "{error:#}"
    );

    let pending = Subscriptions::sent(Vec::new());
    let start = tokio::time::Instant::now();
    let mut stats = StatsCoverage::sent(&symbols, start);
    assert_eq!(
        stats.tick(start + Duration::from_secs(1)),
        (Vec::new(), None)
    );
    tokio::time::advance(super::ws::HANDSHAKE_TIMEOUT + Duration::from_millis(1)).await;
    let now = tokio::time::Instant::now();
    pending.check_deadline().unwrap();
    assert!(pending.book_and_trades_acked());
    let (changes, retry) = stats.tick(now);
    let [Change::Uncovered { state, reason, .. }] = &changes[..] else {
        panic!("{changes:?}")
    };
    assert_eq!(*state, StatsState::TimedOut);
    assert!(reason.contains("not acked within"), "{reason}");
    assert_eq!(retry, None, "retried after the back-off, not at once");
    assert_eq!(stats.tick(now), (Vec::new(), None), "given up on once");
    // An ack after that covers the market, late.
    assert_eq!(
        stats.on_ack(&ack_of(&stats_ack(&["SOL"])), now),
        [Change::Covered {
            symbols: symbols.clone(),
            how: "acked late"
        }]
    );
    assert!(stats.is_covered("SOL"));
    assert_eq!(stats.tick(now + backoff(0)), (Vec::new(), None), "no retry");
}

/// An `error` frame that echoes a `marketStatsV2` subscribe is told apart
/// from every other `error` frame (shapes as Phoenix sent them on
/// 2026-12-18).
#[test]
fn a_stats_error_frame_is_told_apart() {
    let stats_refused = r#"{"channel":"error","error":"Subscription manager failed to process request for client 883a58d1-e218-43b3-a0e9-c68191417c8b: Invalid subscription request: unknown market symbol 'NOPEX'","code":400,"subscription":{"channel":"marketStatsV2","symbols":["SOL","NOPEX"]}}"#;
    assert!(matches!(
        parse_frame(stats_refused).unwrap(),
        WireFrame::StatsError(_)
    ));
    for fatal in [
        r#"{"channel":"error","error":"Subscription manager failed to process request for client 883a58d1-e218-43b3-a0e9-c68191417c8b: Invalid subscription request: unknown market symbol 'NOPEZ'","code":400,"subscription":{"channel":"l2Book","coin":"NOPEZ"}}"#,
        r#"{"channel":"error","error":"Invalid JSON message from WebSocket client: unknown variant `bogus`, expected `subscribe` or `unsubscribe` at line 1 column 15","code":400}"#,
        r#"{"channel":"error","error":"marketStatsV2 is mentioned but not echoed","code":400}"#,
    ] {
        assert!(parse_frame(fatal).is_err(), "{fatal}");
    }
}

/// A refused `marketStatsV2` subscription leaves its market uncovered: the
/// book is recorded on, no funding row is written (the market's anchors
/// included), and the recorder ends only with the socket.
#[test]
fn a_refused_stats_subscription_keeps_the_book_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.pop();
    steps.push(Step::Send(
        json!({
            "channel": "error",
            "error": "Invalid subscription request",
            "code": 400,
            "subscription": {"channel": "marketStatsV2", "symbols": ["SOL"]},
        })
        .to_string(),
    ));
    for slot in 1..=3 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    let views = vec![(
        "/v1/view/exchange/market/SOL".to_owned(),
        serde_json::from_str::<JsonValue>(SOL_VIEW_AFTER).unwrap(),
    )];
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_refused",
        &["SOL"],
        &ws_url,
        &[],
        views,
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 3);
            assert!(
                kinds_of(&funding_segments(root, "SOLUSDCP")).is_empty(),
                "SOL is uncovered"
            );
        },
    );
}

/// Funding that stays off ends the run once the retry time has passed, so
/// that a restart subscribes again; the book recorded until then is kept.
#[test]
fn funding_that_stays_off_ends_the_run_for_a_retry() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.pop();
    steps.push(Step::Send(
        json!({
            "channel": "error",
            "error": "Invalid subscription request",
            "code": 400,
            "subscription": {"channel": "marketStatsV2", "symbols": ["SOL"]},
        })
        .to_string(),
    ));
    // Books for well past the 3 s test retry time.
    for slot in 1..=60 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_retry",
        &["SOL"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("so a restart subscribes again"),
                "{error:#}"
            );
            let books = market_rows(root, "SOLUSDCP").len();
            assert!((20..60).contains(&books), "{books} books kept");
            assert!(kinds_of(&funding_segments(root, "SOLUSDCP")).is_empty());
        },
    );
}

/// A `marketStatsV2` ack that never comes does not stop the recorder once
/// the book and trades acks are in. (A partial and a late ack are in
/// `coverage_tests`.)
#[test]
fn a_stats_ack_that_never_comes_keeps_the_book_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // No stats ack at all, and books past the 2 s ack deadline.
    let mut steps = sends(acks(&["SOL"]));
    steps.pop();
    for slot in 1..=30 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_late",
        &["SOL"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 30);
        },
    );
}

/// Every row kind the recorder writes is valid under the schema and reads
/// back as written; `Projection` keeps its enum slot.
#[test]
fn funding_rows_round_trip_through_avro() {
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let mut rows = play(&mut trackers(), &stats_frames(), |_| SEGMENT);
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    for row in tracker.on_anchor(
        parse_anchor(SOL_VIEW_AFTER.as_bytes(), "SOL").unwrap(),
        STEP_FRAME_NS + 4_000_000_000,
        SEGMENT,
    ) {
        rows.push(("SOL".to_owned(), row));
    }
    let mut writer = Writer::new(&schema, Vec::new());
    for (_, row) in &rows {
        writer.append(row.to_avro()).unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let read: Vec<Value> = Reader::new(&bytes[..])
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(read.len(), rows.len());
    let kinds: Vec<_> = read
        .iter()
        .map(|row| match record_field(row, "rowKind") {
            Value::Enum(index, name) => (*index, name.clone()),
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(kinds.contains(&(1, "SegmentSeed".to_owned())));
    assert!(kinds.contains(&(2, "CumulativeStep".to_owned())));
    assert!(kinds.contains(&(3, "IntervalAnchor".to_owned())));
    let step = read
        .iter()
        .find(|row| matches!(record_field(row, "rowKind"), Value::Enum(2, _)))
        .unwrap();
    assert_eq!(
        record_field(step, "settlementMarkPrice"),
        &Value::Union(1, Box::new(Value::String("44698.0".to_owned())))
    );
    assert_eq!(
        record_field(step, "stepQuoteLotsPerBaseLot"),
        &Value::Union(1, Box::new(Value::Long(56)))
    );
    assert_eq!(record_field(step, "quoteLotDecimals"), &Value::Int(6));
    // The first frame's seeds start a chain; steps continue one; anchors
    // carry no socket continuity.
    let continues = |kind: i32| -> Vec<Value> {
        read.iter()
            .filter(|row| matches!(record_field(row, "rowKind"), Value::Enum(index, _) if *index as i32 == kind))
            .map(|row| record_field(row, "chainContinues").clone())
            .collect()
    };
    let union = |value: Value| Value::Union(1, Box::new(value));
    assert!(
        continues(1)
            .iter()
            .all(|value| *value == union(Value::Boolean(false)))
    );
    assert!(
        continues(2)
            .iter()
            .all(|value| *value == union(Value::Boolean(true)))
    );
    assert_eq!(continues(3), [Value::Union(0, Box::new(Value::Null))]);
    let json: JsonValue = serde_json::from_str(FUNDING_SCHEMA).unwrap();
    assert_eq!(
        json["fields"][0]["type"]["symbols"],
        json!([
            "Reserved0",
            "SegmentSeed",
            "CumulativeStep",
            "IntervalAnchor",
            "Projection"
        ])
    );
    assert_eq!(json["namespace"], "trade.phoenix.funding.v1");
}

pub(super) fn funding_segments(root: &Path, market_dir: &str) -> Vec<std::path::PathBuf> {
    segment_files(&root.join("market_data/phoenix/funding").join(market_dir))
}

fn kinds(path: &Path) -> Vec<String> {
    rows(path)
        .iter()
        .map(|row| match record_field(row, "rowKind") {
            Value::Enum(_, kind) => kind.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// `marketStatsV2` frames arrive about once a second, but only a book or a
/// trade keeps the data-silence limit at bay.
#[test]
fn stats_frames_do_not_keep_the_recorder_alive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = stats_frames();
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    for _ in 0..40 {
        steps.push(Step::Send(frames[0].1.clone()));
        steps.push(Step::Wait(Duration::from_millis(200)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix_with_views(
        &runtime,
        "phoenix_funding_silence",
        &["SOL"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("no book or trade for 3s"),
                "{error:#}"
            );
            // The frames were recorded, though (their BTC and ETH entries,
            // markets not recorded here, are skipped).
            let funding = funding_segments(root, "SOLUSDCP");
            assert_eq!(funding.len(), 1, "{funding:?}");
            assert_eq!(kinds(&funding[0]), ["SegmentSeed"]);
        },
    );
}

/// Stats frames between books take no publisher sequence and join no
/// envelope: the books are published as if they were not there. Their
/// funding rows, and the anchor, go to `phoenix/funding/`, with the market's
/// definition in the header, and are on disk before the segment closes.
#[test]
fn stats_frames_write_funding_rows_and_never_reach_the_live_stream() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = stats_frames();
    let step_at = frames
        .iter()
        .position(|(received_ns, _)| *received_ns == STEP_FRAME_NS)
        .unwrap();
    let mut steps = sends(acks(&["SOL", "BTC", "ETH"]));
    steps.push(Step::Wait(Duration::from_millis(200)));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Wait(Duration::from_millis(100)));
    // One read: a book, the frame before the step and the step frame.
    steps.push(Step::Batch(vec![
        book_frame("SOL", 2, 0, "[[55.72,1.0]]", "[]"),
        frames[step_at - 1].1.clone(),
        frames[step_at].1.clone(),
    ]));
    steps.push(Step::Wait(Duration::from_millis(100)));
    steps.push(Step::Send(book_frame("SOL", 3, 0, "[[55.73,1.0]]", "[]")));
    // Time for the anchor task to answer the step.
    steps.push(Step::Wait(Duration::from_millis(400)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC", "ETH"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let views = vec![(
        "/v1/view/exchange/market/SOL".to_owned(),
        serde_json::from_str::<JsonValue>(SOL_VIEW_AFTER).unwrap(),
    )];
    run_phoenix_with_views(
        &runtime,
        "phoenix_funding_rows",
        &["SOL", "BTC", "ETH"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        views,
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let events = market_segments(root, "SOLUSDCP");
            let sequences: Vec<_> = rows(&events[0])
                .iter()
                .map(|row| record_field(row, "sequenceNumber").clone())
                .collect();
            assert_eq!(sequences, [0, 1, 2].map(Value::Long));
            std::thread::sleep(Duration::from_millis(300));
            let payloads = payloads.lock().unwrap();
            assert_eq!(publisher_sequences(&payloads, "SOLUSDCP"), [0, 1, 2]);
            assert!(publisher_sequences(&payloads, "BTCUSDCP").is_empty());
            assert!(publisher_sequences(&payloads, "ETHUSDCP").is_empty());

            let sol = funding_segments(root, "SOLUSDCP");
            assert_eq!(sol.len(), 1, "{sol:?}");
            assert_eq!(
                segment_definition::<MarketDefinition>(&sol[0]),
                definition("SOL")
            );
            let kinds = kinds(&sol[0]);
            assert!(kinds.contains(&"SegmentSeed".to_owned()), "{kinds:?}");
            assert_eq!(
                kinds
                    .iter()
                    .filter(|kind| *kind == "CumulativeStep")
                    .count(),
                1,
                "{kinds:?}"
            );
            assert!(kinds.contains(&"IntervalAnchor".to_owned()), "{kinds:?}");
            let step = rows(&sol[0])
                .into_iter()
                .find(|row| matches!(record_field(row, "rowKind"), Value::Enum(2, _)))
                .unwrap();
            assert_eq!(
                record_field(&step, "stepQuoteLotsPerBaseLot"),
                &Value::Union(1, Box::new(Value::Long(7)))
            );
            assert_eq!(
                record_field(&step, "settlementMarkPriceTicks"),
                &Value::Union(1, Box::new(Value::Long(5_539)))
            );
            // BTC and ETH: a seed and a step each, no anchor (404).
            for market in ["BTCUSDCP", "ETHUSDCP"] {
                let segments = funding_segments(root, market);
                assert_eq!(kinds_of(&segments), ["SegmentSeed", "CumulativeStep"]);
            }
        },
    );
}

pub(super) fn kinds_of(segments: &[std::path::PathBuf]) -> Vec<String> {
    segments.iter().flat_map(|path| kinds(path)).collect()
}

/// A funding row is in its file as soon as the writer thread writes it, so
/// a killed recorder loses at most the rows still queued for that thread:
/// the open segment reads back before it is closed.
#[test]
fn funding_rows_are_flushed_as_they_are_written() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = stats_frames();
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Send(frames[0].1.clone()));
    // Books keep it alive while the open file is read.
    for slot in 2..20 {
        steps.push(Step::Wait(Duration::from_millis(100)));
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    let name = "phoenix_funding_flush";
    let dir = std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("market_data/phoenix/funding/SOLUSDCP");
    // Read the open segment, `<start>.avro`, while the recorder runs.
    // Started before the run, which may first wait out a segment boundary
    // (up to 25 s) and the environment lock: the reader allows for both.
    let reader = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
            for path in segment_files(&dir) {
                let open = !path.file_stem().unwrap().to_str().unwrap().contains('_');
                if open
                    && let Ok(file) = std::fs::File::open(&path)
                    && let Ok(reader) = Reader::new(file)
                {
                    let rows = reader.filter(Result::is_ok).count();
                    if rows > 0 {
                        return rows;
                    }
                }
            }
        }
        0
    });
    run_phoenix_with_views(
        &runtime,
        name,
        &["SOL"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(
                kinds_of(&funding_segments(root, "SOLUSDCP")),
                ["SegmentSeed"]
            );
        },
    );
    assert_eq!(
        reader.join().unwrap(),
        1,
        "the seed was readable while its segment was open"
    );
}

/// A local market view whose answers come from `answer`, given how many
/// requests came before; returns its URL and that count.
fn views(
    runtime: &tokio::runtime::Runtime,
    answer: impl Fn(usize) -> (u16, JsonValue) + Send + Sync + 'static,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let served = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = std::sync::Arc::clone(&served);
    let url = runtime.block_on(crate::test_env::serve_json(move |target, _| {
        assert_eq!(target, "/v1/view/exchange/market/SOL");
        answer(count.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }));
    (url, served)
}

fn quick_policy() -> AnchorPolicy {
    AnchorPolicy {
        chase_every: Duration::from_millis(50),
        chase_limit: Duration::from_millis(400),
        heartbeat: Duration::from_secs(3_600),
        retry_after_failure: Duration::from_millis(50),
        default_backoff: Duration::from_millis(300),
        startup_spacing: Duration::ZERO,
        request_gap: Duration::ZERO,
        request_timeout: Duration::from_secs(2),
        hour: Duration::from_secs(3_600),
        boundary_offset: Duration::from_millis(100),
    }
}

const NS: i64 = 1_000_000_000;
/// 08:00 and 09:00 UTC on the fixtures' day, Unix seconds.
const EIGHT: i64 = 1_797_580_800;
const NINE: i64 = 1_797_584_400;

/// A wall clock (Unix nanoseconds) that reads `start_ns` now and runs on
/// with the monotonic clock.
fn wall_from(start_ns: i64) -> impl Fn() -> i64 + Send + Sync + Copy + 'static {
    let origin = std::time::Instant::now();
    move || start_ns + i64::try_from(origin.elapsed().as_nanos()).unwrap()
}

struct Poller {
    steps: tokio::sync::mpsc::UnboundedSender<StepSeen>,
    anchors: tokio::sync::mpsc::UnboundedReceiver<Anchor>,
    counters: std::sync::Arc<AnchorCounters>,
}

/// A SOL poller with [`quick_policy`], its wall clock half way through the
/// 08:00 hour, far from a boundary.
fn start_poller(runtime: &tokio::runtime::Runtime, url: String) -> Poller {
    start_poller_at(
        runtime,
        url,
        &["SOL"],
        quick_policy(),
        wall_from((EIGHT + 1_800) * NS),
    )
}

fn start_poller_at(
    runtime: &tokio::runtime::Runtime,
    url: String,
    symbols: &[&str],
    policy: AnchorPolicy,
    wall: impl Fn() -> i64 + Send + 'static,
) -> Poller {
    let (steps, steps_rx) = tokio::sync::mpsc::unbounded_channel();
    let (anchors_tx, anchors) = tokio::sync::mpsc::unbounded_channel();
    let counters = std::sync::Arc::new(AnchorCounters::default());
    runtime.spawn(poll_anchors(
        http_fetch(reqwest::Client::new(), url, policy.request_timeout),
        symbols.iter().map(|symbol| (*symbol).to_owned()).collect(),
        policy,
        wall,
        super::rest_hold::SavedHold::nowhere(),
        std::sync::Arc::clone(&counters),
        steps_rx,
        anchors_tx,
    ));
    Poller {
        steps,
        anchors,
        counters,
    }
}

fn drain(anchors: &mut tokio::sync::mpsc::UnboundedReceiver<Anchor>) -> Vec<i64> {
    let mut starts = Vec::new();
    while let Ok(anchor) = anchors.try_recv() {
        starts.push(anchor.funding_start_interval);
    }
    starts
}

fn load(counter: &std::sync::atomic::AtomicU64) -> u64 {
    counter.load(std::sync::atomic::Ordering::SeqCst)
}

/// A poller on the paused clock, its wall clock starting at `start_ns`,
/// answered by `answer(symbol, wall time)`; returns it and what it fetched.
fn paused_poller(
    symbols: &[&str],
    policy: AnchorPolicy,
    start_ns: i64,
    answer: impl Fn(&str, i64) -> Answer + Send + Sync + 'static,
) -> (Poller, Fetches) {
    let wall = paused_wall(start_ns);
    let (fetch, fetches) = fake_views(wall, answer);
    (spawn_poller(fetch, symbols, policy, wall), fetches)
}

/// Answers by how many requests came before: `answer(count)`.
fn counted(
    answer: impl Fn(usize) -> JsonValue + Send + Sync + 'static,
) -> impl Fn(&str, i64) -> Answer + Send + Sync + 'static {
    let asked = std::sync::atomic::AtomicUsize::new(0);
    move |_, _| {
        (
            200,
            answer(asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst)),
        )
    }
}

/// Half way through the 08:00 hour, far from a boundary.
const MID_EIGHT: i64 = (EIGHT + 1_800) * NS;

/// After a step, the anchor is fetched again every `chase_every` until its
/// interval start moves, then only on the heartbeat.
#[tokio::test(start_paused = true)]
async fn after_a_step_the_anchor_is_chased_until_the_interval_moves() {
    let before: JsonValue = serde_json::from_str(SOL_VIEW_BEFORE).unwrap();
    let after: JsonValue = serde_json::from_str(SOL_VIEW_AFTER).unwrap();
    // The start-up fetch and two chase fetches see 08:00; then 09:00.
    let answer = counted(move |count| {
        if count < 3 {
            before.clone()
        } else {
            after.clone()
        }
    });
    let (mut poller, fetches) = paused_poller(&["SOL"], quick_policy(), MID_EIGHT, answer);
    run_for(10).await;
    assert_eq!(drain(&mut poller.anchors), [EIGHT], "start-up fetch");
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(1_000).await;
    assert_eq!(drain(&mut poller.anchors), [EIGHT, EIGHT, NINE]);
    assert_eq!(
        offsets_ms(&fetches, MID_EIGHT),
        [0, 60, 110, 160],
        "chased every 50 ms from the step, none once the interval moved"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
    assert_eq!(load(&poller.counters.failures), 0);
}

/// An interval start that never moves is chased for `chase_limit`, then
/// given up on and counted.
#[tokio::test(start_paused = true)]
async fn a_chase_that_never_sees_the_interval_move_gives_up_and_counts() {
    let before: JsonValue = serde_json::from_str(SOL_VIEW_BEFORE).unwrap();
    let (poller, fetches) = paused_poller(
        &["SOL"],
        quick_policy(),
        MID_EIGHT,
        counted(move |_| before.clone()),
    );
    run_for(10).await;
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(2_000).await;
    assert_eq!(load(&poller.counters.gave_up), 1);
    assert_eq!(
        offsets_ms(&fetches, MID_EIGHT),
        [0, 60, 110, 160, 210, 260, 310, 360, 410],
        "chased from the step for 400 ms, then nothing until the heartbeat"
    );
}

/// A 429 holds every request for the back-off; a failure is counted and
/// retried. Neither ends the task. Over real HTTP, so the status codes and
/// bodies go through the fetch the recorder uses.
#[test]
fn rate_limits_and_failures_are_counted_and_retried() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let after: JsonValue = serde_json::from_str(SOL_VIEW_AFTER).unwrap();
    let (url, served) = views(&runtime, move |count| match count {
        0 => (429, json!({"error": "slow down"})),
        1 => (500, json!({"error": "oops"})),
        2 => (200, json!({"not": "a market view"})),
        _ => (200, after.clone()),
    });
    let mut poller = start_poller(&runtime, url);
    let fetches = || served.load(std::sync::atomic::Ordering::SeqCst);
    assert!(wait_for(|| load(&poller.counters.rate_limited) == 1));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(fetches(), 1, "held by the 429's back-off");
    assert!(wait_for(|| fetches() >= 4));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(load(&poller.counters.failures), 2);
    assert_eq!(drain(&mut poller.anchors), [1_797_584_400]);
}

fn sol_step(counter: i64) -> StepSeen {
    StepSeen {
        symbol: "SOL".to_owned(),
        counter,
    }
}

/// Wait up to 3 s for `done`.
fn wait_for(done: impl Fn() -> bool) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    done()
}

/// When REST already shows the step before the socket does (the start-up
/// or heartbeat fetch landed just after the crank), the step is not chased:
/// the interval it would wait for has already moved.
#[tokio::test(start_paused = true)]
async fn a_step_the_anchor_already_showed_is_not_chased() {
    let after: JsonValue = serde_json::from_str(SOL_VIEW_AFTER).unwrap();
    let (mut poller, fetches) = paused_poller(
        &["SOL"],
        quick_policy(),
        MID_EIGHT,
        counted(move |_| after.clone()),
    );
    run_for(10).await;
    assert_eq!(drain(&mut poller.anchors), [NINE]);
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(700).await;
    assert_eq!(count(&fetches), 1, "no chase fetch");
    assert_eq!(load(&poller.counters.gave_up), 0);
    // A step to a counter the anchor has not shown is chased as usual.
    poller.steps.send(sol_step(54_028)).unwrap();
    run_for(1_000).await;
    assert_eq!(load(&poller.counters.gave_up), 1);
}

/// A market view whose `statsSnapshot` names `start` and `counter`.
fn view_at(view: &str, start: i64, counter: i64) -> JsonValue {
    let mut view: JsonValue = serde_json::from_str(view).unwrap();
    let snapshot = &mut view["statsSnapshot"];
    snapshot["fundingStartIntervalTimestamp"] = json!(start.to_string());
    snapshot["cumulativeFundingRate"] = json!(counter.to_string());
    view
}

/// `(symbol, wall time)` of each request a fake market view answered.
type Fetches = std::sync::Arc<std::sync::Mutex<Vec<(String, i64)>>>;

fn count(fetches: &Fetches) -> usize {
    fetches.lock().unwrap().len()
}

fn times(fetches: &Fetches) -> Vec<i64> {
    fetches.lock().unwrap().iter().map(|(_, at)| *at).collect()
}

/// `(interval start, counter)` of each anchor read so far.
fn drain_anchors(anchors: &mut tokio::sync::mpsc::UnboundedReceiver<Anchor>) -> Vec<(i64, i64)> {
    let mut read = Vec::new();
    while let Ok(anchor) = anchors.try_recv() {
        read.push((anchor.funding_start_interval, anchor.counter));
    }
    read
}

/// An hour whose funding is zero steps no counter, so no step starts a
/// chase. The fetch just after the boundary still writes an anchor naming
/// the new hour, with the counter unchanged, `boundary_offset` after the
/// boundary.
#[tokio::test(start_paused = true)]
async fn a_zero_step_hour_is_anchored_just_after_the_boundary() {
    let boundary = NINE * NS;
    // REST names 09:00 from the boundary on; the counter does not move.
    let (mut poller, fetches) = paused_poller(
        &["SOL"],
        quick_policy(),
        boundary - 200_000_000,
        move |_, now| {
            let start = if now < boundary { EIGHT } else { NINE };
            (200, view_at(SOL_VIEW_BEFORE, start, 54_014))
        },
    );
    run_for(1_000).await;
    assert_eq!(
        drain_anchors(&mut poller.anchors),
        [(EIGHT, 54_014), (NINE, 54_014)]
    );
    assert_eq!(
        offsets_ms(&fetches, boundary),
        [-200, 100],
        "start-up, then the boundary offset; nothing more until the heartbeat"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// A boundary fetch that still sees the old hour is chased every
/// `chase_every` until the interval start reaches the new hour.
#[tokio::test(start_paused = true)]
async fn a_boundary_fetch_that_sees_the_old_hour_is_chased_until_it_moves() {
    let policy = AnchorPolicy {
        chase_every: Duration::from_millis(100),
        chase_limit: Duration::from_secs(1),
        ..quick_policy()
    };
    let boundary = NINE * NS;
    // REST is late: it names 09:00 only 250 ms after the boundary, after
    // the boundary fetch (100 ms) and the first chase fetch (200 ms).
    let (mut poller, fetches) =
        paused_poller(&["SOL"], policy, boundary - 200_000_000, move |_, now| {
            let start = if now < boundary + 250_000_000 {
                EIGHT
            } else {
                NINE
            };
            (200, view_at(SOL_VIEW_BEFORE, start, 54_014))
        });
    run_for(1_500).await;
    assert_eq!(
        drain_anchors(&mut poller.anchors),
        [
            (EIGHT, 54_014),
            (EIGHT, 54_014),
            (EIGHT, 54_014),
            (NINE, 54_014)
        ]
    );
    assert_eq!(
        offsets_ms(&fetches, boundary),
        [-200, 100, 200, 300],
        "no fetch once the hour is seen"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// An interval start that never reaches the new hour is chased for
/// `chase_limit`, then given up on and counted.
#[tokio::test(start_paused = true)]
async fn a_boundary_fetch_that_never_sees_the_new_hour_gives_up_and_counts() {
    let boundary = NINE * NS;
    let (poller, fetches) =
        paused_poller(&["SOL"], quick_policy(), boundary - 200_000_000, |_, _| {
            (200, view_at(SOL_VIEW_BEFORE, EIGHT, 54_014))
        });
    run_for(2_000).await;
    assert_eq!(load(&poller.counters.gave_up), 1);
    assert_eq!(
        offsets_ms(&fetches, boundary),
        [-200, 100, 150, 200, 250, 300, 350, 400, 450, 500],
        "chased from the boundary fetch for 400 ms, then nothing"
    );
}

/// The policy for the coincidence tests: chase fetches 300 ms apart, so a
/// second chase would show as a fetch between them.
fn slow_chase_policy() -> AnchorPolicy {
    AnchorPolicy {
        chase_every: Duration::from_millis(300),
        chase_limit: Duration::from_secs(2),
        ..quick_policy()
    }
}

/// REST for the coincidence tests: 08:00 and the old counter until 200 ms
/// after the boundary, then 09:00 and the stepped one.
fn stepping_view(now: i64) -> JsonValue {
    if now < NINE * NS + 200_000_000 {
        view_at(SOL_VIEW_BEFORE, EIGHT, 54_014)
    } else {
        view_at(SOL_VIEW_BEFORE, NINE, 54_021)
    }
}

/// A step seen just before the boundary's fetch time starts its chase; the
/// boundary's fetch, due first, is that chase's first fetch, and no second
/// chase starts.
#[tokio::test(start_paused = true)]
async fn a_step_at_the_boundary_is_chased_once() {
    let boundary = NINE * NS;
    let (mut poller, fetches) = paused_poller(
        &["SOL"],
        slow_chase_policy(),
        boundary - 100_000_000,
        |_, now| (200, stepping_view(now)),
    );
    // The step at 09:00:00.020: its chase would first fetch at .320, the
    // boundary fetch is at .100.
    run_for(120).await;
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(1_500).await;
    assert!(drain_anchors(&mut poller.anchors).contains(&(NINE, 54_021)));
    assert_eq!(
        offsets_ms(&fetches, boundary),
        [-100, 100, 400],
        "start-up, boundary, one chase"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// A step seen while the boundary's chase runs starts no second chase.
#[tokio::test(start_paused = true)]
async fn a_step_during_the_boundary_chase_is_not_chased_again() {
    let boundary = NINE * NS;
    let (mut poller, fetches) = paused_poller(
        &["SOL"],
        slow_chase_policy(),
        boundary - 100_000_000,
        |_, now| (200, stepping_view(now)),
    );
    // The boundary fetch at 09:00:00.100 sees 08:00; the step at .150.
    run_for(250).await;
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(1_500).await;
    assert!(drain_anchors(&mut poller.anchors).contains(&(NINE, 54_021)));
    assert_eq!(
        offsets_ms(&fetches, boundary),
        [-100, 100, 400],
        "start-up, boundary, one chase: the step started no second one"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// Started between a boundary and its fetch, the poller still fetches for
/// that boundary, but only the markets whose anchor does not show it yet.
#[tokio::test(start_paused = true)]
async fn a_market_already_showing_the_hour_is_not_fetched_for_it() {
    let boundary = NINE * NS;
    let (poller, fetches) = paused_poller(
        &["SOL", "BTC"],
        quick_policy(),
        boundary + 20_000_000,
        move |symbol, now| {
            let view = match symbol {
                // SOL's crank already ran; BTC's runs 50 ms later.
                "SOL" => view_at(SOL_VIEW_BEFORE, NINE, 54_021),
                _ if now < boundary + 70_000_000 => view_at(BTC_VIEW_BEFORE, EIGHT, 93_645),
                _ => view_at(BTC_VIEW_BEFORE, NINE, 93_645),
            };
            (200, view)
        },
    );
    run_for(1_000).await;
    let symbols: Vec<String> = fetches
        .lock()
        .unwrap()
        .iter()
        .map(|(symbol, _)| symbol.clone())
        .collect();
    assert_eq!(symbols, ["SOL", "BTC", "BTC"]);
    assert_eq!(offsets_ms(&fetches, boundary), [20, 20, 100]);
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// The boundary fetch comes back every hour, placed from the wall clock:
/// here a one-second hour whose interval start REST moves on time.
#[tokio::test(start_paused = true)]
async fn the_boundary_fetch_repeats_every_hour() {
    let policy = AnchorPolicy {
        hour: Duration::from_secs(1),
        ..quick_policy()
    };
    let first = NINE * NS;
    let (mut poller, fetches) = paused_poller(&["SOL"], policy, first - 100_000_000, |_, now| {
        (200, view_at(SOL_VIEW_BEFORE, now.div_euclid(NS), 54_014))
    });
    run_for(2_500).await;
    let starts: Vec<i64> = drain_anchors(&mut poller.anchors)
        .iter()
        .map(|(start, _)| *start)
        .collect();
    assert_eq!(starts, [NINE - 1, NINE, NINE + 1, NINE + 2]);
    assert_eq!(
        offsets_ms(&fetches, first),
        [-100, 100, 1_100, 2_100],
        "each a boundary offset after its boundary"
    );
    assert_eq!(load(&poller.counters.gave_up), 0);
}

// ---------------------------------------------------------------------------
// The poller on a paused clock
// ---------------------------------------------------------------------------

/// A wall clock (Unix nanoseconds) that reads `start_ns` now and runs on
/// with tokio's clock, so a paused test moves both together.
fn paused_wall(start_ns: i64) -> impl Fn() -> i64 + Send + Sync + Copy + 'static {
    let origin = tokio::time::Instant::now();
    move || start_ns + i64::try_from(origin.elapsed().as_nanos()).unwrap()
}

/// What a market view request answers: a status and a body.
type Answer = (u16, JsonValue);

/// An in-memory market view: `answer(symbol, wall time)` for each request,
/// read as the HTTP fetch reads one. Returns the fetch and what it was asked,
/// when.
fn fake_views(
    wall: impl Fn() -> i64 + Send + Sync + 'static,
    answer: impl Fn(&str, i64) -> Answer + Send + Sync + 'static,
) -> (
    impl FnMut(String) -> super::funding::FetchFuture + Send,
    Fetches,
) {
    let fetches = Fetches::default();
    let log = std::sync::Arc::clone(&fetches);
    let answer = std::sync::Arc::new(answer);
    let fetch = move |symbol: String| -> super::funding::FetchFuture {
        let now = wall();
        log.lock().unwrap().push((symbol.clone(), now));
        let (status, body) = answer(&symbol, now);
        Box::pin(async move {
            match status {
                200 => match parse_anchor(body.to_string().as_bytes(), &symbol) {
                    Ok(anchor) => Fetched::Anchor(anchor),
                    Err(err) => Fetched::Failed(format!("{err:#}")),
                },
                429 => Fetched::RateLimited(None),
                other => Fetched::Failed(format!("HTTP {other}")),
            }
        })
    };
    (fetch, fetches)
}

/// Spawn a poller on the current (paused) runtime.
fn spawn_poller(
    fetch: impl FnMut(String) -> super::funding::FetchFuture + Send + 'static,
    symbols: &[&str],
    policy: AnchorPolicy,
    wall: impl Fn() -> i64 + Send + 'static,
) -> Poller {
    spawn_poller_saving(
        fetch,
        symbols,
        policy,
        wall,
        super::rest_hold::SavedHold::nowhere(),
    )
}

/// [`spawn_poller`], saving its holds to `saved`.
fn spawn_poller_saving(
    fetch: impl FnMut(String) -> super::funding::FetchFuture + Send + 'static,
    symbols: &[&str],
    policy: AnchorPolicy,
    wall: impl Fn() -> i64 + Send + 'static,
    saved: super::rest_hold::SavedHold,
) -> Poller {
    let (steps, steps_rx) = tokio::sync::mpsc::unbounded_channel();
    let (anchors_tx, anchors) = tokio::sync::mpsc::unbounded_channel();
    let counters = std::sync::Arc::new(AnchorCounters::default());
    tokio::spawn(poll_anchors(
        fetch,
        symbols.iter().map(|symbol| (*symbol).to_owned()).collect(),
        policy,
        wall,
        saved,
        std::sync::Arc::clone(&counters),
        steps_rx,
        anchors_tx,
    ));
    Poller {
        steps,
        anchors,
        counters,
    }
}

/// Let the paused clock run on by `millis`.
async fn run_for(millis: u64) {
    tokio::time::sleep(Duration::from_millis(millis)).await;
}

/// Offsets in ms from `origin` (Unix ns) of each fetch.
fn offsets_ms(fetches: &Fetches, origin: i64) -> Vec<i64> {
    times(fetches)
        .iter()
        .map(|at| (at - origin) / 1_000_000)
        .collect()
}

/// A step's chase first fetches `chase_every` after the step, not at once:
/// REST usually still shows the old interval just after the socket's step.
#[tokio::test(start_paused = true)]
async fn a_steps_chase_first_fetches_one_chase_interval_after_it() {
    let start = (EIGHT + 1_800) * NS;
    let wall = paused_wall(start);
    let (fetch, fetches) = fake_views(wall, |_, _| (200, view_at(SOL_VIEW_BEFORE, EIGHT, 54_014)));
    let poller = spawn_poller(fetch, &["SOL"], quick_policy(), wall);
    run_for(10).await;
    assert_eq!(offsets_ms(&fetches, start), [0], "the start-up fetch");
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(49).await;
    assert_eq!(count(&fetches), 1, "no fetch at the step itself");
    run_for(2).await;
    assert_eq!(offsets_ms(&fetches, start), [0, 60]);
}

// ---------------------------------------------------------------------------
// Reading the rows back: every interval observed, a confirmed zero or unknown
// ---------------------------------------------------------------------------

/// What the rows say about one funding interval.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Interval {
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
pub(super) struct Gap {
    pub(super) from: i64,
    pub(super) to: i64,
    pub(super) total: i64,
    pub(super) intervals: Vec<i64>,
}

/// One market's rows, read.
#[derive(Debug, Default)]
pub(super) struct Read {
    pub(super) intervals: std::collections::BTreeMap<i64, Interval>,
    pub(super) gaps: Vec<Gap>,
    /// Observed steps no anchor names.
    pub(super) unnamed: Vec<i64>,
}

/// How long after both an interval's start and the first anchor naming it a
/// joined socket row must come for an interval with no step to be a zero:
/// REST can lead the socket by seconds, and a frame can come up to 30 s
/// after the one before it.
const ZERO_MARGIN_NS: i64 = 60 * NS;

/// How long before an hour a step that hour names may be received: a
/// receive clock a little behind Phoenix's. An hour names a step received
/// from this long before it to its end, and no other.
const NAMING_LEAD_NS: i64 = 60 * NS;

/// Whether a row came from the socket: a `CumulativeStep`, or a
/// `SegmentSeed` written from a stats frame (`chainContinues` set, or in a
/// file from before that field, slot above 0). An anchor-written seed has
/// slot 0 and no `chainContinues`; a socket seed's slot may be null.
fn from_socket(row: &FundingRow) -> bool {
    row.kind == RowKind::CumulativeStep
        || (row.kind == RowKind::SegmentSeed
            && (row.chain_continues.is_some() || row.slot.is_some_and(|slot| slot > 0)))
}

/// Whether `row` continues the chain from the socket row `before`: a step
/// from its counter, or a seed marked as continuing at the same counter.
fn joined(before: &FundingRow, row: &FundingRow) -> bool {
    match row.kind {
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
/// zero only when joined socket rows run from before its start to
/// [`ZERO_MARGIN_NS`] after both its start and the first anchor naming it;
/// otherwise it is unknown. An interval any anchor gave a
/// `fundingIntervalSeconds` other than 3,600 for is unsupported. A gap
/// lists every hour that may have settled inside it, named by an anchor or
/// not, each unknown.
pub(super) fn read_hours(rows: &[FundingRow]) -> Read {
    // Runs of joined socket rows, as (first, last) receive times.
    let mut runs: Vec<(i64, i64)> = Vec::new();
    // (row index, step, counter before, counter after, receive time) of
    // observed steps.
    let mut payments = Vec::new();
    // (counter before, counter after, receive time before, receive time after).
    let mut breaks = Vec::new();
    let mut previous: Option<&FundingRow> = None;
    for (at, row) in rows.iter().enumerate() {
        if !from_socket(row) {
            continue;
        }
        match previous {
            Some(before) if joined(before, row) => {
                runs.last_mut().unwrap().1 = row.received_ns;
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
                runs.push((row.received_ns, row.received_ns));
            }
            None => runs.push((row.received_ns, row.received_ns)),
        }
        previous = Some(row);
    }
    // (row index, interval start, counter, receive time) of each anchor.
    let anchors: Vec<(usize, i64, i64, i64)> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.kind == RowKind::IntervalAnchor)
        .map(|(at, row)| {
            (
                at,
                row.funding_start_interval.unwrap(),
                row.counter,
                row.received_ns,
            )
        })
        .collect();
    let hour_ns = i64::from(FUNDING_INTERVAL_SECONDS) * NS;
    // Whether the hour starting at `start` (Unix seconds) can name a step
    // received at `received_ns`.
    let names = |start: i64, received_ns: i64| {
        (start * NS - NAMING_LEAD_NS..start * NS + hour_ns).contains(&received_ns)
    };
    let mut read = Read::default();
    let mut observed: std::collections::BTreeMap<i64, Vec<i64>> = Default::default();
    let mut unnamed_at = Vec::new();
    for (at, step, from, to, received_ns) in payments {
        let old = anchors
            .iter()
            .filter(|(anchor_at, _, counter, _)| *anchor_at < at && *counter == from)
            .map(|(_, start, _, _)| *start)
            .max();
        match anchors.iter().find(|(_, start, counter, _)| {
            *counter == to && old.is_none_or(|old| *start >= old) && names(*start, received_ns)
        }) {
            Some((_, start, _, _)) => observed.entry(*start).or_default().push(step),
            None => {
                read.unnamed.push(step);
                unnamed_at.push(received_ns);
            }
        }
    }
    for (_, start, _, _) in &anchors {
        let first_named = anchors
            .iter()
            .filter(|(_, other, _, _)| other == start)
            .map(|(_, _, _, received_ns)| *received_ns)
            .min()
            .unwrap();
        let start_ns = start * NS;
        let hourly = rows.iter().all(|row| {
            row.kind != RowKind::IntervalAnchor
                || row.funding_start_interval != Some(*start)
                || row.funding_interval_seconds == Some(3_600)
        });
        let interval = if !hourly {
            Interval::Unsupported
        } else if let Some(steps) = observed.get(start) {
            Interval::Observed(steps.clone())
        } else if runs.iter().any(|(first, last)| {
            *first < start_ns && *last >= start_ns.max(first_named) + ZERO_MARGIN_NS
        }) {
            Interval::ConfirmedZero
        } else {
            Interval::Unknown
        };
        read.intervals.insert(*start, interval);
    }
    // An hour that may hold a payment no anchor names is unknown, whether an
    // anchor named it or not: it is no zero, and its total is not known.
    for received_ns in unnamed_at {
        for ns in [received_ns, received_ns + NAMING_LEAD_NS] {
            let hour = ns.div_euclid(hour_ns) * hour_ns / NS;
            let interval = read.intervals.entry(hour).or_insert(Interval::Unknown);
            if *interval != Interval::Unsupported {
                *interval = Interval::Unknown;
            }
        }
    }
    for (from, to, after_ns, before_ns) in breaks {
        let inside = |start: i64| start * NS <= before_ns && start * NS + ZERO_MARGIN_NS > after_ns;
        // Hours on the grid that may have settled in the gap and that no
        // anchor named (the recorder was down, REST with it): unknown too.
        let mut hour = ((after_ns - ZERO_MARGIN_NS).div_euclid(hour_ns) + 1) * hour_ns / NS;
        while hour * NS <= before_ns {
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
        let intervals = read
            .intervals
            .iter()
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
    read
}

/// `read`'s intervals in order.
fn intervals(read: &Read) -> Vec<(i64, Interval)> {
    read.intervals
        .iter()
        .map(|(start, interval)| (*start, interval.clone()))
        .collect()
}

/// A gap from `from` to `to` that the intervals starting at `starts` may
/// have settled in.
fn gap(from: i64, to: i64, starts: &[i64]) -> Gap {
    Gap {
        from,
        to,
        total: to - from,
        intervals: starts.to_vec(),
    }
}

/// What the recorder saw, in order, each at whole milliseconds since the
/// scenario's start.
#[derive(Clone, Debug)]
enum Seen {
    /// A stats frame showing this counter.
    Frame(i64),
    /// A REST anchor: interval start (Unix seconds) and counter.
    Anchor(i64, i64),
    /// A REST anchor whose market view gave this `fundingIntervalSeconds`.
    AnchorEvery(i64, i64, i32),
    /// The recorder restarted: a new tracker, a new connection.
    Restart,
}

/// A stats frame every second from `from` to `to` seconds (inclusive), the
/// counter as `counter(second)` gives it.
fn every_second(from: i64, to: i64, counter: impl Fn(i64) -> i64) -> Vec<(i64, Seen)> {
    (from..=to)
        .map(|second| (second * 1_000 + 500, Seen::Frame(counter(second))))
        .collect()
}

/// Feed `seen` (sorted by time) to a SOL tracker with 900 s segments, as the
/// recorder would, starting at Unix second `origin`; every row, in order.
fn record_scenario(origin: i64, mut seen: Vec<(i64, Seen)>) -> Vec<FundingRow> {
    seen.sort_by_key(|(at, _)| *at);
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let mut rows = Vec::new();
    for (slot, (at_ms, what)) in seen.into_iter().enumerate() {
        let received_ns = origin * NS + at_ms * 1_000_000;
        let segment = received_ns - received_ns.rem_euclid(900 * NS);
        match what {
            Seen::Frame(counter) => {
                let entry = StatsEntry {
                    counter,
                    venue_ns: received_ns / NS * NS,
                    slot: Some(400_000_000 + i64::try_from(slot).unwrap()),
                    slot_index: Some(0),
                    mark_price: Some("55.39".to_owned()),
                    mark_price_slot: Some(400_000_000),
                    oracle_price: Some("55.4".to_owned()),
                };
                rows.extend(tracker.on_stats(&entry, received_ns, segment).unwrap());
            }
            Seen::Anchor(start, counter) | Seen::AnchorEvery(start, counter, _) => {
                let interval = match what {
                    Seen::AnchorEvery(_, _, seconds) => seconds,
                    _ => 3_600,
                };
                let anchor = Anchor {
                    symbol: "SOL".to_owned(),
                    slot: 400_000_000 + i64::try_from(slot).unwrap(),
                    slot_index: 1,
                    funding_start_interval: start,
                    counter,
                    funding_interval_seconds: Some(interval),
                    funding_period_seconds: Some(28_800),
                    max_funding_rate_per_interval: Some(1_305),
                };
                rows.extend(tracker.on_anchor(anchor, received_ns, segment));
            }
            Seen::Restart => tracker = FundingTracker::new("SOL", units("SOL")),
        }
    }
    rows
}

/// Four hours as Phoenix and the recorder can see them, read back by the
/// documented rule: each is observed, a confirmed zero or unknown.
///
/// - 09:00, REST behind the socket: the first chase fetch after the step
///   still shows 08:00 and the old counter;
/// - 10:00, REST ahead of the socket: the boundary fetch shows the new hour
///   and counter before the socket's step. It is the segment's first row,
///   so the segment's seed is written from it (slot 0), as at 10:15;
/// - 11:00, a zero hour: no counter moves, the boundary fetch names it,
///   and the socket's chain runs on to the 11:15 seed;
/// - 12:00, the recorder restarts across the boundary: the step spans the
///   restart, so it is a gap's total and the hour is unknown;
/// - 08:00, before the first frame, is unknown too.
#[test]
fn every_hour_is_observed_a_confirmed_zero_or_unknown() {
    let origin = EIGHT;
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 54_014,
        s if s < hour(2) + 3 => 54_021,
        s if s < hour(4) => 54_025,
        _ => 54_030,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 54_014)),
        // 09:00: the step at :02; the chase fetch at :12 still sees 08:00,
        // the one at :22 sees 09:00.
        (hour(1) * 1_000 + 12_000, Seen::Anchor(EIGHT, 54_014)),
        (hour(1) * 1_000 + 22_000, Seen::Anchor(NINE, 54_021)),
        // 10:00: the boundary fetch at :00.400 already sees the step the
        // socket shows at :03.
        (hour(2) * 1_000 + 400, Seen::Anchor(NINE + 3_600, 54_025)),
        // 10:15: the segment's first row is an anchor.
        (
            hour(2) * 1_000 + 900_000 + 100,
            Seen::Anchor(NINE + 3_600, 54_025),
        ),
        // 11:00: no step; the boundary fetch names the hour.
        (hour(3) * 1_000 + 5_000, Seen::Anchor(NINE + 7_200, 54_025)),
        // 11:59:30 the recorder stops; it is back at 12:00:20.
        (hour(4) * 1_000 - 30_000, Seen::Restart),
        (
            hour(4) * 1_000 + 20_200,
            Seen::Anchor(NINE + 10_800, 54_030),
        ),
    ];
    seen.extend(every_second(0, hour(4) - 31, counter));
    seen.extend(every_second(hour(4) + 20, hour(4) + 60, counter));
    let rows = record_scenario(origin, seen);
    let anchor_seeds: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == RowKind::SegmentSeed && row.slot == Some(0))
        .collect();
    assert_eq!(
        anchor_seeds.len(),
        2,
        "the 10:00 and 10:15 segments' seeds came from their first anchors"
    );
    assert!(
        rows.iter()
            .filter(|row| row.kind == RowKind::CumulativeStep)
            .all(|row| row.funding_start_interval.is_none()),
        "a step row names no interval"
    );
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Observed(vec![7])),
            (NINE + 3_600, Interval::Observed(vec![4])),
            (NINE + 7_200, Interval::ConfirmedZero),
            (NINE + 10_800, Interval::Unknown),
        ],
        "{rows:#?}"
    );
    assert_eq!(read.gaps, [gap(54_025, 54_030, &[NINE + 10_800])]);
    assert!(read.unnamed.is_empty());
}

/// A SOL stats entry showing `counter` at `(slot, slot_index)`.
fn stats_entry(counter: i64, slot: i64, slot_index: i32) -> StatsEntry {
    StatsEntry {
        counter,
        venue_ns: NINE * NS,
        slot: Some(slot),
        slot_index: Some(slot_index),
        mark_price: Some("55.39".to_owned()),
        mark_price_slot: Some(slot),
        oracle_price: Some("55.4".to_owned()),
    }
}

/// A frame that steps back in `(slot, slotIndex)` is skipped and counted:
/// read in order it would turn one step into a step, a step back and a
/// step again.
#[test]
fn a_stats_frame_that_steps_back_is_skipped() {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let mut rows = Vec::new();
    for (at, (counter, slot, index)) in [
        (54_014, 100, 5),
        (54_021, 102, 0),
        // Older than the step frame: the old counter.
        (54_014, 101, 9),
        (54_014, 101, 10),
        (54_021, 102, 1),
        (54_021, 103, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let received_ns = NINE * NS + i64::try_from(at).unwrap() * NS;
        rows.extend(
            tracker
                .on_stats(&stats_entry(counter, slot, index), received_ns, NINE * NS)
                .unwrap(),
        );
    }
    let read: Vec<_> = rows
        .iter()
        .map(|row| (row.kind, row.counter, row.step))
        .collect();
    assert_eq!(
        read,
        [
            (RowKind::SegmentSeed, 54_014, None),
            (RowKind::CumulativeStep, 54_021, Some(7)),
        ]
    );
    assert_eq!(tracker.stepped_back(), 2);
}

/// Feed `entries` of `(seconds after 09:00, counter, slot, slotIndex)` to a
/// SOL tracker in one segment; every row.
fn feed(tracker: &mut FundingTracker, entries: &[(i64, i64, i64, i32)]) -> Vec<FundingRow> {
    let mut rows = Vec::new();
    for &(second, counter, slot, index) in entries {
        rows.extend(
            tracker
                .on_stats(
                    &stats_entry(counter, slot, index),
                    (NINE + second) * NS,
                    NINE * NS,
                )
                .unwrap(),
        );
    }
    rows
}

/// An exact copy of an entry already read, the same `(slot, slotIndex)` and
/// counter, is ignored and counted. It does not count as a fresh frame
/// either: a copy arriving 20 s after the original does not keep a 35 s
/// silence from breaking the chain.
#[test]
fn exact_duplicate_stats_are_ignored() {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed(
        &mut tracker,
        &[
            (0, 54_014, 100, 5),
            (20, 54_014, 100, 5),
            (35, 54_021, 101, 0),
            (36, 54_021, 101, 0),
        ],
    );
    let read: Vec<_> = rows
        .iter()
        .map(|row| (row.kind, row.counter, row.chain_continues))
        .collect();
    assert_eq!(
        read,
        [
            (RowKind::SegmentSeed, 54_014, Some(false)),
            (RowKind::SegmentSeed, 54_021, Some(false)),
        ]
    );
    assert_eq!(tracker.duplicates(), 2);
    assert_eq!(tracker.conflicts(), 0);
    assert_eq!(tracker.stalls(), 1);
}

/// Two different counters at one `(slot, slotIndex)` cannot both be right:
/// the second is not written, is counted, and breaks the chain, so no false
/// step (and no false step back) is written, and the next frame starts a new
/// chain.
#[test]
fn a_conflicting_counter_at_one_key_writes_no_step() {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed(
        &mut tracker,
        &[
            (0, 54_014, 100, 5),
            (1, 54_021, 100, 5),
            (2, 54_014, 101, 0),
            (3, 54_014, 102, 0),
        ],
    );
    let read: Vec<_> = rows
        .iter()
        .map(|row| (row.kind, row.counter, row.chain_continues))
        .collect();
    assert_eq!(
        read,
        [
            (RowKind::SegmentSeed, 54_014, Some(false)),
            (RowKind::SegmentSeed, 54_014, Some(false)),
        ]
    );
    assert_eq!(tracker.conflicts(), 1);
    assert_eq!(tracker.duplicates(), 0);
}

/// A market whose stats stop for an hour while the socket lives, from
/// 08:59:50 to 10:00:40, misses two steps, +7 at 09:00 and +9 at 10:00. The
/// first frame back writes no step but a seed of its own counter that does
/// not continue the chain, so the +16 is one gap's total and neither hour
/// is given it, or called a zero: both are unknown. A shorter pause (29 s,
/// across 11:00) still continues the chain, and its step is observed.
#[test]
fn a_two_hour_outage_keeps_its_total_and_both_hours_unknown() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 54_014,
        s if s < hour(2) + 2 => 54_021,
        s if s < hour(3) + 2 => 54_030,
        _ => 54_032,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 54_014)),
        (hour(1) * 1_000 + 5_000, Seen::Anchor(NINE, 54_021)),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 54_030)),
        (hour(3) * 1_000 + 5_000, Seen::Anchor(NINE + 7_200, 54_032)),
    ];
    seen.extend(every_second(0, hour(1) - 10, counter));
    seen.extend(every_second(hour(2) + 40, hour(3) - 20, counter));
    seen.extend(every_second(hour(3) + 9, hour(3) + 60, counter));
    let rows = record_scenario(EIGHT, seen);
    let steps: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == RowKind::CumulativeStep)
        .map(|row| (row.previous, row.step))
        .collect();
    assert_eq!(steps, [(Some(54_030), Some(2))], "only the short pause");
    let back = rows
        .iter()
        .find(|row| row.kind == RowKind::SegmentSeed && row.counter == 54_030)
        .unwrap();
    assert_eq!(back.chain_continues, Some(false));
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Unknown),
            (NINE + 3_600, Interval::Unknown),
            (NINE + 7_200, Interval::Observed(vec![2])),
        ],
        "{rows:#?}"
    );
    assert_eq!(read.gaps, [gap(54_014, 54_030, &[NINE, NINE + 3_600])]);
}

/// When the recorder itself is down across three settlements (08:59:50 to
/// 11:00:40, missing +7, +9 and +2), no anchor names 09:00 or 10:00. The
/// gap still lists every hour that may have settled inside it, each
/// unknown, and the +18 goes to none of them, not even to 11:00, the one
/// hour an anchor named after the return.
#[test]
fn a_recorder_outage_lists_the_hours_no_anchor_named() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 54_014,
        s if s < hour(2) + 2 => 54_021,
        s if s < hour(3) + 2 => 54_030,
        _ => 54_032,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 54_014)),
        (hour(1) * 1_000 - 5_000, Seen::Restart),
        (hour(3) * 1_000 + 41_000, Seen::Anchor(NINE + 7_200, 54_032)),
    ];
    seen.extend(every_second(0, hour(1) - 10, counter));
    seen.extend(every_second(hour(3) + 40, hour(3) + 1_200, counter));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Unknown),
            (NINE + 3_600, Interval::Unknown),
            (NINE + 7_200, Interval::Unknown),
        ],
        "{rows:#?}"
    );
    assert_eq!(
        read.gaps,
        [gap(54_014, 54_032, &[NINE, NINE + 3_600, NINE + 7_200])]
    );
}

/// A step the socket saw but no anchor names (REST never answered) is
/// reported as unnamed, not given to an hour, and the hour it came in is
/// unknown.
#[test]
fn a_step_no_anchor_names_is_reported_unnamed() {
    let counter = |second: i64| if second < 3_602 { 54_014 } else { 54_021 };
    let rows = record_scenario(EIGHT, every_second(2_640, 3_700, counter));
    assert!(rows.iter().any(|row| row.kind == RowKind::CumulativeStep));
    let read = read_hours(&rows);
    assert_eq!(intervals(&read), [(NINE, Interval::Unknown)]);
    assert_eq!(read.unnamed, [7]);
}

/// The counter goes 100 to 107 at 09:00 and back to 100 at 10:00, and REST
/// is down for the whole 09:00 hour, so no anchor shows 107. The -7 is
/// 10:00's, named by the 10:00 anchor, never 08:00's, the hour of the only
/// earlier anchor showing 100: an hour names only a step received from 60 s
/// before it to an hour after it. 10:00 took the -7, so it is no zero. The
/// +7 no anchor names is reported unnamed, and its hour, 09:00, is unknown.
#[test]
fn a_repeated_counter_is_not_named_by_an_older_hour() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 100,
        s if s < hour(2) + 2 => 107,
        _ => 100,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        // REST is down from 08:50 until 10:00.
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 100)),
        (hour(2) * 1_000 + 903_000, Seen::Anchor(NINE + 3_600, 100)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Unknown),
            (NINE + 3_600, Interval::Observed(vec![-7])),
        ],
        "{rows:#?}"
    );
    assert_eq!(read.unnamed, [7]);
    assert!(read.gaps.is_empty());
}

/// The counter goes 100, 107 at 09:00, 100 at 10:00 and 107 again at 11:00,
/// and REST is down for the 10:00 hour. The 09:00 anchor showing 107 is an
/// earlier hour's by 11:00: it names the first +7 only, and 11:00's own
/// anchor names the second, so 11:00 is no zero. The -7 no anchor names is
/// unnamed, and 10:00 is unknown.
#[test]
fn a_revisited_counter_is_named_in_its_own_hour() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 100,
        s if s < hour(2) + 2 => 107,
        s if s < hour(3) + 2 => 100,
        _ => 107,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (hour(1) * 1_000 + 5_000, Seen::Anchor(NINE, 107)),
        (hour(1) * 1_000 + 903_000, Seen::Anchor(NINE, 107)),
        // REST is down from 09:15 until 11:00.
        (hour(3) * 1_000 + 5_000, Seen::Anchor(NINE + 7_200, 107)),
        (hour(3) * 1_000 + 903_000, Seen::Anchor(NINE + 7_200, 107)),
    ];
    seen.extend(every_second(0, hour(3) + 1_800, counter));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Observed(vec![7])),
            (NINE + 3_600, Interval::Unknown),
            (NINE + 7_200, Interval::Observed(vec![7])),
        ],
        "{rows:#?}"
    );
    assert_eq!(read.unnamed, [-7]);
    assert!(read.gaps.is_empty());
}

/// REST is down for the whole 09:00 hour while the socket runs. The +7 at
/// 09:00 is unnamed, not given to 10:00 because 10:00's anchors show 107,
/// and 09:00 is unknown. 10:00, where the counter did not move and the
/// socket's chain ran across, is a confirmed zero.
#[test]
fn a_step_in_an_hour_rest_missed_is_unnamed_not_given_to_the_next() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| if second < hour(1) + 2 { 100 } else { 107 };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        // REST is down from 08:50 until 10:00.
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 107)),
        (hour(2) * 1_000 + 903_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Unknown),
            (NINE + 3_600, Interval::ConfirmedZero),
        ],
        "{rows:#?}"
    );
    assert_eq!(read.unnamed, [7]);
    assert!(read.gaps.is_empty());
}

/// The socket's +7 at 09:00 and REST naming 09:00 at 09:00:05 with the
/// counter from before it, then down until 10:00 (or, with
/// `fundingIntervalSeconds` 28,800, an hour the hourly reading does not
/// cover). No anchor names the +7.
fn old_counter_at_nine(nine: Seen) -> Read {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| if second < hour(1) + 2 { 100 } else { 107 };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (hour(1) * 1_000 + 5_000, nine),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    read_hours(&record_scenario(EIGHT, seen))
}

/// An hour holding a step no anchor names is unknown, not a zero, though it
/// took no named step: here an anchor named 09:00 with the counter from
/// before the +7.
#[test]
fn an_hour_holding_an_unnamed_step_is_no_zero() {
    let read = old_counter_at_nine(Seen::Anchor(NINE, 100));
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.intervals[&(NINE + 3_600)], Interval::ConfirmedZero);
    assert_eq!(read.unnamed, [7]);
}

/// The same with an anchor giving 09:00 a non-hourly interval: the hour
/// stays unsupported.
#[test]
fn an_unsupported_hour_holding_an_unnamed_step_stays_unsupported() {
    let read = old_counter_at_nine(Seen::AnchorEvery(NINE, 100, 28_800));
    assert_eq!(read.intervals[&NINE], Interval::Unsupported);
    assert_eq!(read.unnamed, [7]);
}

/// An hour holding a step no anchor names is unknown, not observed with a
/// partial total: REST is behind until 09:15 and then shows 110, after both
/// the +7 at 09:00 and a +3 at 09:10, so the +3 is named and the +7 is not,
/// and 09:00 is not `Observed([3])`.
#[test]
fn an_hour_holding_an_unnamed_step_has_no_partial_total() {
    let hour = |n: i64| n * 3_600;
    let counter = |second: i64| match second {
        s if s < hour(1) + 2 => 100,
        s if s < hour(1) + 602 => 107,
        _ => 110,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (hour(1) * 1_000 + 5_000, Seen::Anchor(EIGHT, 100)),
        (hour(1) * 1_000 + 903_000, Seen::Anchor(NINE, 110)),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 110)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    let read = read_hours(&record_scenario(EIGHT, seen));
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.intervals[&(NINE + 3_600)], Interval::ConfirmedZero);
    assert_eq!(read.unnamed, [7]);
}

/// An hour names a step received up to 60 s before it (a receive clock
/// behind Phoenix's): 59.5 s before 09:00 the +7 is 09:00's. Received 60.5 s
/// before, it is in 08:00, which no anchor showing 107 names: it is unnamed
/// and 08:00 unknown, and 09:00, where the counter then did not move, is a
/// confirmed zero.
#[test]
fn an_hour_names_steps_from_60_s_before_it() {
    for (step_second, expected, unnamed) in [
        (3_540, Interval::Observed(vec![7]), vec![]),
        (3_539, Interval::ConfirmedZero, vec![7]),
    ] {
        let counter = move |second: i64| if second < step_second { 100 } else { 107 };
        let mut seen = vec![
            (100, Seen::Anchor(EIGHT, 100)),
            (3_000_000, Seen::Anchor(EIGHT, 100)),
            (3_605_000, Seen::Anchor(NINE, 107)),
        ];
        seen.extend(every_second(2_640, 4_800, counter));
        let rows = record_scenario(EIGHT, seen);
        let read = read_hours(&rows);
        assert_eq!(
            intervals(&read),
            [(EIGHT, Interval::Unknown), (NINE, expected)],
            "{rows:#?}"
        );
        assert_eq!(read.unnamed, unnamed);
    }
}

/// SOL's frames every second from 08:44 to `until` seconds past 08:00,
/// except from `pause_from` to `pause_to`, at `counter(second)`.
fn frames_around_nine(
    pause_from: i64,
    pause_to: i64,
    until: i64,
    counter: impl Fn(i64) -> i64 + Copy,
) -> Vec<(i64, Seen)> {
    let mut seen = every_second(2_640, pause_from, counter);
    seen.extend(every_second(pause_to, until, counter));
    seen
}

/// A 25 s pause and a 32 s stall across the 09:00 rotation, with the counter
/// unchanged and REST naming 09:00 at 09:00:20, write the same seed at the
/// same time with the same counter; only `chainContinues` tells them apart.
/// After the pause the hour is a confirmed zero; after the stall it is
/// unknown, inside a gap of total 0.
#[test]
fn a_zero_needs_joined_socket_rows_across_the_settlement() {
    let flat = |_: i64| 54_014;
    let scenario = |pause_from: i64| {
        let mut seen = frames_around_nine(pause_from, 3_612, 4_800, flat);
        seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
        seen.push((3_620_000, Seen::Anchor(NINE, 54_014)));
        record_scenario(EIGHT, seen)
    };
    // Last frame before 09:00 at 08:59:47.5 (25 s) or 08:59:40.5 (32 s).
    let paused = scenario(3_587);
    let stalled = scenario(3_580);
    let seed_at_nine = |rows: &[FundingRow]| {
        rows.iter()
            .find(|row| {
                row.kind == RowKind::SegmentSeed
                    && row.received_ns == (NINE + 12) * NS + 500_000_000
            })
            .unwrap()
            .clone()
    };
    let (paused_seed, stalled_seed) = (seed_at_nine(&paused), seed_at_nine(&stalled));
    assert_eq!(paused_seed.counter, stalled_seed.counter);
    assert_eq!(paused_seed.chain_continues, Some(true));
    assert_eq!(stalled_seed.chain_continues, Some(false));

    let read = read_hours(&paused);
    assert_eq!(
        read.intervals[&NINE],
        Interval::ConfirmedZero,
        "{paused:#?}"
    );
    assert!(read.gaps.is_empty());
    let read = read_hours(&stalled);
    assert_eq!(read.intervals[&NINE], Interval::Unknown, "{stalled:#?}");
    assert_eq!(read.gaps, [gap(54_014, 54_014, &[NINE])]);
}

/// A zero is decided by joined socket rows on both sides of the settlement,
/// whichever row opens the segment, and only once a joined row comes well
/// after both the hour and the anchor naming it.
///
/// - REST ahead of the socket: the anchor naming 09:00 comes at 09:00:00.2,
///   before the segment's first frame, so the 09:00 segment's seed is
///   written from it (slot 0) and holds no socket row; the 09:15 seed still
///   joins the chain, and the hour is a confirmed zero.
/// - REST behind: the anchor naming 09:00 comes at 09:14:30; the 09:15:00.5
///   seed is 30 s after it, too soon, and the hour stays unknown until a
///   later joined row (here the 09:30 seed) comes.
/// - Frames that stop at 09:00:30 for good leave only the 09:00:00.5 seed
///   after the hour: unknown, with no gap, since nothing came back.
#[test]
fn a_zero_waits_for_a_joined_row_after_the_hour_and_its_anchor() {
    let flat = |_: i64| 54_014;
    let read_with = |anchor_ms: i64, until: i64| {
        let mut seen = frames_around_nine(3_599, 3_600, until, flat);
        seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
        seen.push((anchor_ms, Seen::Anchor(NINE, 54_014)));
        let rows = record_scenario(EIGHT, seen);
        (read_hours(&rows), rows)
    };
    let (ahead, rows) = read_with(3_600_200, 4_800);
    assert!(
        rows.iter()
            .any(|row| row.kind == RowKind::SegmentSeed && row.slot == Some(0)),
        "the 09:00 segment opens with an anchor's seed"
    );
    assert_eq!(ahead.intervals[&NINE], Interval::ConfirmedZero);
    let (behind, _) = read_with(4_470_000, 4_800);
    assert_eq!(behind.intervals[&NINE], Interval::Unknown);
    let (behind, _) = read_with(4_470_000, 5_700);
    assert_eq!(behind.intervals[&NINE], Interval::ConfirmedZero);
    let (stopped, _) = read_with(3_605_000, 3_630);
    assert_eq!(stopped.intervals[&NINE], Interval::Unknown);
    assert!(stopped.gaps.is_empty());
}

/// Steps that cancel are never a zero. Across an outage (+7 at 09:00, -7 at
/// 10:00), the counter is back where it was: a gap of total 0, both hours
/// unknown. Seen by the socket within one hour (+7 at 09:00, -7 at 09:20),
/// both steps are observed in 09:00, the anchor at 09:30 still naming it with
/// the counter back, and 10:00 is a confirmed zero.
#[test]
fn offsetting_steps_are_not_a_zero() {
    let hour = |n: i64| n * 3_600;
    let across = |second: i64| match second {
        s if s < hour(1) + 2 => 54_014,
        s if s < hour(2) + 2 => 54_021,
        _ => 54_014,
    };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 54_014)),
        (hour(1) * 1_000 + 5_000, Seen::Anchor(NINE, 54_021)),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 54_014)),
    ];
    seen.extend(every_second(0, hour(1) - 10, across));
    seen.extend(every_second(hour(2) + 40, hour(2) + 1_200, across));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.intervals[&(NINE + 3_600)], Interval::Unknown);
    assert_eq!(read.gaps, [gap(54_014, 54_014, &[NINE, NINE + 3_600])]);

    let within = |second: i64| match second {
        s if s < hour(1) + 2 => 54_014,
        s if s < hour(1) + 1_200 => 54_021,
        _ => 54_014,
    };
    let mut seen = vec![
        (2_700_000, Seen::Anchor(EIGHT, 54_014)),
        (hour(1) * 1_000 + 5_000, Seen::Anchor(NINE, 54_021)),
        (hour(1) * 1_000 + 1_800_000, Seen::Anchor(NINE, 54_014)),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 54_014)),
    ];
    seen.extend(every_second(2_640, hour(2) + 1_200, within));
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Observed(vec![7, -7])),
            (NINE + 3_600, Interval::ConfirmedZero),
        ],
        "{rows:#?}"
    );
    assert!(read.gaps.is_empty() && read.unnamed.is_empty());
}

/// Anchors name intervals but never vouch for them: with no socket rows, or
/// none after the socket stopped, every interval they name is unknown.
#[test]
fn an_anchor_without_socket_data_is_unknown() {
    let only_anchors = record_scenario(
        EIGHT,
        vec![
            (100, Seen::Anchor(EIGHT, 54_014)),
            (3_605_000, Seen::Anchor(NINE, 54_014)),
            (7_205_000, Seen::Anchor(NINE + 3_600, 54_021)),
        ],
    );
    assert!(only_anchors.iter().all(|row| !from_socket(row)));
    let read = read_hours(&only_anchors);
    assert_eq!(
        intervals(&read),
        [
            (EIGHT, Interval::Unknown),
            (NINE, Interval::Unknown),
            (NINE + 3_600, Interval::Unknown),
        ]
    );
    assert!(read.gaps.is_empty() && read.unnamed.is_empty());

    // Frames until 08:30; anchors go on naming 09:00 and 10:00.
    let mut seen = every_second(0, 1_800, |_| 54_014);
    seen.push((100, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_605_000, Seen::Anchor(NINE, 54_014)));
    seen.push((7_205_000, Seen::Anchor(NINE + 3_600, 54_021)));
    let read = read_hours(&record_scenario(EIGHT, seen));
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.intervals[&(NINE + 3_600)], Interval::Unknown);
}

/// A restart that spans the settlement (stopped at 08:59:50, back at
/// 09:00:20) leaves 09:00 unknown, whether the counter stepped across it (a
/// gap of +7) or not (a gap of 0): the first frame after the restart starts
/// a new chain.
#[test]
fn a_restart_across_the_settlement_leaves_its_hour_unknown() {
    for (after, total) in [(54_021, 7), (54_014, 0)] {
        let counter = move |second: i64| if second < 3_602 { 54_014 } else { after };
        let mut seen = every_second(2_640, 3_590, counter);
        seen.push((3_595_000, Seen::Restart));
        seen.extend(every_second(3_620, 4_800, counter));
        seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
        seen.push((3_621_000, Seen::Anchor(NINE, after)));
        let rows = record_scenario(EIGHT, seen);
        let read = read_hours(&rows);
        assert_eq!(read.intervals[&NINE], Interval::Unknown, "{rows:#?}");
        assert_eq!(read.gaps, [gap(54_014, 54_014 + total, &[NINE])]);
    }
}

/// Funding files written before `chainContinues` existed still decode with
/// the schema that has it, every row reading null, and still read: ORCA's
/// exact 19:00 step is observed, as before.
#[test]
fn old_funding_files_read_with_unknown_continuity() {
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let reader = Reader::with_schema(&schema, ORCA_SEGMENT_1900).unwrap();
    let writer = serde_json::to_value(reader.writer_schema()).unwrap();
    assert!(
        writer["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|field| field["name"] != "chainContinues"),
        "the fixture was written before the field existed"
    );
    let values: Vec<Value> = reader.map(Result::unwrap).collect();
    assert_eq!(values.len(), 3);
    for value in &values {
        assert_eq!(
            record_field(value, "chainContinues"),
            &Value::Union(0, Box::new(Value::Null))
        );
    }
    let rows = segment_rows(ORCA_SEGMENT_1900);
    assert!(rows.iter().all(|row| row.chain_continues.is_none()));
    let read = read_hours(&rows);
    assert_eq!(
        intervals(&read),
        [(1_797_620_400, Interval::Observed(vec![-8]))]
    );
    assert!(read.gaps.is_empty());
}

/// A market view whose `fundingIntervalSeconds` is not 3,600 is counted on
/// every anchor and warned about once per market, and its anchor records
/// the interval it gave. The recorder still fetches on the hour, so the
/// reader marks every interval such an anchor names unsupported, even one
/// the socket covered with no step.
#[tokio::test(start_paused = true)]
async fn a_non_hourly_interval_is_marked_unsupported() {
    let policy = AnchorPolicy {
        heartbeat: Duration::from_millis(100),
        ..quick_policy()
    };
    let (mut poller, _) = paused_poller(
        &["SOL", "BTC"],
        policy,
        (EIGHT + 1_800) * NS,
        |symbol, _| {
            let mut view = view_at(
                if symbol == "SOL" {
                    SOL_VIEW_BEFORE
                } else {
                    BTC_VIEW_BEFORE
                },
                EIGHT,
                54_014,
            );
            if symbol == "SOL" {
                view["fundingIntervalSeconds"] = json!(28_800);
            }
            (200, view)
        },
    );
    run_for(1_000).await;
    let mut odd = 0;
    let mut hourly = 0;
    while let Ok(anchor) = poller.anchors.try_recv() {
        match anchor.symbol.as_str() {
            "SOL" => {
                assert_eq!(anchor.funding_interval_seconds, Some(28_800));
                odd += 1;
            }
            _ => {
                assert_eq!(anchor.funding_interval_seconds, Some(3_600));
                hourly += 1;
            }
        }
    }
    assert!(odd > 1 && hourly > 1, "{odd} {hourly}");
    assert_eq!(load(&poller.counters.non_hourly), odd);

    let flat = |_: i64| 54_014;
    let mut seen = frames_around_nine(3_599, 3_600, 4_800, flat);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_605_000, Seen::AnchorEvery(NINE, 54_014, 28_800)));
    let rows = record_scenario(EIGHT, seen);
    assert_eq!(
        rows.iter()
            .rev()
            .find(|row| row.kind == RowKind::IntervalAnchor)
            .unwrap()
            .funding_interval_seconds,
        Some(28_800)
    );
    let read = read_hours(&rows);
    assert_eq!(read.intervals[&EIGHT], Interval::Unknown);
    assert_eq!(read.intervals[&NINE], Interval::Unsupported);
}

/// The markets' start-up fetches go `startup_spacing` apart, not all at
/// once.
#[tokio::test(start_paused = true)]
async fn start_up_fetches_are_spaced() {
    let start = (EIGHT + 1_800) * NS;
    let wall = paused_wall(start);
    let (fetch, fetches) = fake_views(wall, |symbol, _| {
        let view = if symbol == "SOL" {
            SOL_VIEW_BEFORE
        } else {
            BTC_VIEW_BEFORE
        };
        let mut view: JsonValue = serde_json::from_str(view).unwrap();
        view["symbol"] = json!(symbol);
        (200, view)
    });
    let policy = AnchorPolicy {
        startup_spacing: Duration::from_secs(1),
        ..quick_policy()
    };
    let _poller = spawn_poller(fetch, &["SOL", "BTC", "ETH"], policy, wall);
    run_for(2_500).await;
    let symbols: Vec<String> = fetches
        .lock()
        .unwrap()
        .iter()
        .map(|(symbol, _)| symbol.clone())
        .collect();
    assert_eq!(symbols, ["SOL", "BTC", "ETH"]);
    assert_eq!(offsets_ms(&fetches, start), [0, 1_000, 2_000]);
}

/// `n` market names, `M00` on.
fn many_markets(n: usize) -> Vec<String> {
    (0..n).map(|index| format!("M{index:02}")).collect()
}

/// SOL's view renamed to `symbol`, naming `start` with `counter`.
fn named_view(symbol: &str, start: i64, counter: i64) -> JsonValue {
    let mut view = view_at(SOL_VIEW_BEFORE, start, counter);
    view["symbol"] = json!(symbol);
    view
}

/// A policy whose requests go at least 20 ms apart, chasing for long enough
/// that pacing 30 markets never runs a chase out.
fn paced_policy() -> AnchorPolicy {
    AnchorPolicy {
        request_gap: Duration::from_millis(20),
        chase_limit: Duration::from_secs(5),
        ..quick_policy()
    }
}

/// Every request in `fetches` began at least `gap_ms` after the one before.
fn assert_spaced(fetches: &Fetches, gap_ms: i64) {
    let at = times(fetches);
    for pair in at.windows(2) {
        assert!(
            pair[1] - pair[0] >= gap_ms * 1_000_000,
            "requests {} ms apart: {:?}",
            (pair[1] - pair[0]) / 1_000_000,
            offsets_ms(fetches, at[0])
        );
    }
}

/// The last anchor read for each market.
fn last_starts(anchors: &mut tokio::sync::mpsc::UnboundedReceiver<Anchor>) -> Vec<(String, i64)> {
    let mut last = std::collections::BTreeMap::new();
    while let Ok(anchor) = anchors.try_recv() {
        last.insert(anchor.symbol, anchor.funding_start_interval);
    }
    last.into_iter().collect()
}

/// An hour's boundary makes every market due at once; the requests still
/// go out `request_gap` apart, the first at the boundary offset and none
/// before, each market once. REST here moves 300 ms after the boundary,
/// part way through the round: the markets fetched before then are chased,
/// and their chases wait behind the first fetches of the rest.
#[tokio::test(start_paused = true)]
async fn boundary_fetches_of_many_markets_go_out_a_gap_apart() {
    let boundary = NINE * NS;
    let markets = many_markets(30);
    let symbols: Vec<&str> = markets.iter().map(String::as_str).collect();
    // The start-up round (30 requests, 20 ms apart) ends 420 ms before the
    // boundary.
    let (mut poller, fetches) = paused_poller(
        &symbols,
        paced_policy(),
        boundary - 1_000_000_000,
        move |symbol, now| {
            let start = if now < boundary + 300_000_000 {
                EIGHT
            } else {
                NINE
            };
            (200, named_view(symbol, start, 54_014))
        },
    );
    run_for(3_000).await;
    assert_spaced(&fetches, 20);
    let after: Vec<(String, i64)> = fetches
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, at)| *at >= boundary)
        .map(|(symbol, at)| (symbol.clone(), (at - boundary) / 1_000_000))
        .collect();
    let first: Vec<i64> = after.iter().take(30).map(|(_, at)| *at).collect();
    assert_eq!(
        first,
        (0..30).map(|place| 100 + 20 * place).collect::<Vec<_>>(),
        "from the boundary offset, 20 ms apart"
    );
    let mut first_symbols: Vec<&str> = after.iter().take(30).map(|(s, _)| s.as_str()).collect();
    first_symbols.sort_unstable();
    assert_eq!(first_symbols, symbols, "every market once before any chase");
    // Fetched at 100-280 ms, ten markets saw 08:00 and were chased once.
    assert_eq!(after.len(), 40, "{after:?}");
    let chased: Vec<&str> = after[30..].iter().map(|(s, _)| s.as_str()).collect();
    assert_eq!(chased, symbols[..10]);
    let last = last_starts(&mut poller.anchors);
    assert_eq!(last.len(), 30);
    assert!(last.iter().all(|(_, start)| *start == NINE), "{last:?}");
    assert_eq!(load(&poller.counters.failures), 0);
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// Steps seen on every market in the same second make every chase due at
/// once; the chase fetches go out `request_gap` apart, none before
/// `chase_every` after the steps.
#[tokio::test(start_paused = true)]
async fn chases_of_steps_seen_at_once_go_out_a_gap_apart() {
    let markets = many_markets(30);
    let symbols: Vec<&str> = markets.iter().map(String::as_str).collect();
    let stepped = MID_EIGHT + 1_000_000_000;
    let (mut poller, fetches) =
        paused_poller(&symbols, paced_policy(), MID_EIGHT, move |symbol, now| {
            let view = if now < stepped {
                named_view(symbol, EIGHT, 54_014)
            } else {
                named_view(symbol, NINE, 54_021)
            };
            (200, view)
        });
    run_for(1_000).await;
    assert_eq!(count(&fetches), 30, "the start-up round");
    for symbol in &markets {
        poller
            .steps
            .send(StepSeen {
                symbol: symbol.clone(),
                counter: 54_021,
            })
            .unwrap();
    }
    run_for(2_000).await;
    assert_spaced(&fetches, 20);
    let chases: Vec<i64> = offsets_ms(&fetches, stepped)[30..].to_vec();
    assert_eq!(
        chases,
        (0..30).map(|place| 50 + 20 * place).collect::<Vec<_>>(),
        "from chase_every after the steps, 20 ms apart"
    );
    let last = last_starts(&mut poller.anchors);
    assert_eq!(last.len(), 30);
    assert!(last.iter().all(|(_, start)| *start == NINE), "{last:?}");
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// A 429 at the boundary holds every request; when the hold ends, the
/// markets left waiting go out `request_gap` apart, not all at once.
#[tokio::test(start_paused = true)]
async fn the_backlog_a_hold_leaves_goes_out_a_gap_apart() {
    let boundary = NINE * NS;
    let markets = many_markets(30);
    let symbols: Vec<&str> = markets.iter().map(String::as_str).collect();
    let asked = std::sync::atomic::AtomicUsize::new(0);
    // The first boundary request (the 31st) is refused, with no
    // `Retry-After`: the 300 ms back-off.
    let (mut poller, fetches) = paused_poller(
        &symbols,
        paced_policy(),
        boundary - 1_000_000_000,
        move |symbol, now| {
            if asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 30 {
                return (429, json!({"error": "slow down"}));
            }
            let start = if now < boundary { EIGHT } else { NINE };
            (200, named_view(symbol, start, 54_014))
        },
    );
    run_for(3_000).await;
    assert_spaced(&fetches, 20);
    let after: Vec<i64> = offsets_ms(&fetches, boundary)[30..].to_vec();
    let mut expected = vec![100];
    expected.extend((0..30).map(|place| 400 + 20 * place));
    assert_eq!(after, expected, "the 429, its hold, then 20 ms apart");
    assert_eq!(load(&poller.counters.rate_limited), 1);
    let last = last_starts(&mut poller.anchors);
    assert_eq!(last.len(), 30);
    assert!(last.iter().all(|(_, start)| *start == NINE), "{last:?}");
    assert_eq!(load(&poller.counters.gave_up), 0);
}

/// `PHOENIX_ANCHOR_REQUEST_GAP_MS`: the poller's default when unset (500 ms,
/// 5 ms in test builds), whole milliseconds up to 10,000, `0` for no gap,
/// and anything else refused at startup.
#[test]
fn the_anchor_request_gap_is_read_from_the_environment() {
    let read = |value: Option<&str>| {
        let mut read = None;
        crate::test_env::with_env(&[("PHOENIX_ANCHOR_REQUEST_GAP_MS", value)], || {
            read = Some(super::config::anchor_request_gap_env());
        });
        read.unwrap()
    };
    assert_eq!(read(None).unwrap(), None);
    assert_eq!(
        AnchorPolicy::default().request_gap,
        Duration::from_millis(5)
    );
    assert_eq!(read(Some("250")).unwrap(), Some(Duration::from_millis(250)));
    assert_eq!(read(Some("0")).unwrap(), Some(Duration::ZERO));
    assert_eq!(
        read(Some("10000")).unwrap(),
        Some(Duration::from_millis(10_000))
    );
    for bad in ["10001", "-1", "0.5", "half"] {
        assert!(read(Some(bad)).is_err(), "{bad}");
    }
}

/// The anchor task starts once the subscriptions are acked, not when the
/// recorder starts: with the acks 500 ms late, the anchor row follows them.
#[test]
fn anchors_are_fetched_after_the_acks() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = vec![
        Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")),
        Step::Wait(Duration::from_millis(500)),
    ];
    steps.extend(sends(acks(&["SOL"])));
    steps.push(Step::Send(book_frame("SOL", 2, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Wait(Duration::from_millis(300)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    let views = vec![(
        "/v1/view/exchange/market/SOL".to_owned(),
        serde_json::from_str::<JsonValue>(SOL_VIEW_AFTER).unwrap(),
    )];
    run_phoenix_with_views(
        &runtime,
        "phoenix_anchor_after_acks",
        &["SOL"],
        &ws_url,
        &[],
        views,
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let received = |row: &Value| match record_field(row, "receivedTimestampNs") {
                Value::Long(ns) => *ns,
                other => panic!("{other:?}"),
            };
            let books = market_rows(root, "SOLUSDCP");
            let funding = rows(&funding_segments(root, "SOLUSDCP")[0]);
            let anchor = funding
                .iter()
                .find(|row| matches!(record_field(row, "rowKind"), Value::Enum(3, _)))
                .expect("an anchor row");
            assert!(
                received(anchor) >= received(&books[0]) + 400_000_000,
                "the anchor came {} ms after the first image",
                (received(anchor) - received(&books[0])) / 1_000_000
            );
        },
    );
}

/// `PHOENIX_ANCHOR_REQUEST_GAP_MS` reaches the recorder's poller: with a
/// 400 ms gap, BTC's start-up anchor comes at least 400 ms after SOL's,
/// not the 10 ms start-up spacing of a test build.
#[test]
fn the_anchor_request_gap_setting_spaces_the_recorders_requests() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL", "BTC"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Wait(Duration::from_millis(900)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    let views = vec![
        (
            "/v1/view/exchange/market/SOL".to_owned(),
            serde_json::from_str::<JsonValue>(SOL_VIEW_AFTER).unwrap(),
        ),
        (
            "/v1/view/exchange/market/BTC".to_owned(),
            serde_json::from_str::<JsonValue>(BTC_VIEW_AFTER).unwrap(),
        ),
    ];
    run_phoenix_with_views(
        &runtime,
        "phoenix_anchor_request_gap",
        &["SOL", "BTC"],
        &ws_url,
        &[("PHOENIX_ANCHOR_REQUEST_GAP_MS", Some("400"))],
        views,
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let anchor_at = |market: &str| {
                let funding = rows(&funding_segments(root, market)[0]);
                let anchor = funding
                    .iter()
                    .find(|row| matches!(record_field(row, "rowKind"), Value::Enum(3, _)))
                    .unwrap_or_else(|| panic!("an anchor row for {market}"));
                match record_field(anchor, "receivedTimestampNs") {
                    Value::Long(ns) => *ns,
                    other => panic!("{other:?}"),
                }
            };
            let (sol, btc) = (anchor_at("SOLUSDCP"), anchor_at("BTCUSDCP"));
            assert!(
                btc >= sol + 400_000_000,
                "BTC's anchor came {} ms after SOL's",
                (btc - sol) / 1_000_000
            );
        },
    );
}

/// A 429's hold does not count toward a chase's limit: here the chase
/// would give up 400 ms after the step, but a 300 ms hold pushes that to
/// 700 ms, and the new interval, served from 600 ms, is reached.
#[tokio::test(start_paused = true)]
async fn a_rate_limit_hold_does_not_run_down_a_chase() {
    let start = (EIGHT + 1_800) * NS;
    let wall = paused_wall(start);
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (fetch, fetches) = fake_views(wall, move |_, now| {
        match asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            1 => (429, json!({"error": "slow down"})),
            _ if now - start >= 600_000_000 => (200, view_at(SOL_VIEW_BEFORE, NINE, 54_021)),
            _ => (200, view_at(SOL_VIEW_BEFORE, EIGHT, 54_014)),
        }
    });
    let mut poller = spawn_poller(fetch, &["SOL"], quick_policy(), wall);
    run_for(10).await;
    poller.steps.send(sol_step(54_021)).unwrap();
    run_for(1_000).await;
    let offsets = offsets_ms(&fetches, start);
    assert_eq!(offsets[..3], [0, 60, 360], "{offsets:?}");
    assert_eq!(load(&poller.counters.rate_limited), 1);
    assert_eq!(load(&poller.counters.gave_up), 0, "{offsets:?}");
    assert_eq!(drain(&mut poller.anchors).last(), Some(&NINE));
    assert_eq!(
        offsets.len(),
        8,
        "no fetch once the new hour is read: {offsets:?}"
    );
}

/// A market view answering 429 with each of `retry_after` in turn (`None`:
/// no header), then SOL's view after the 09:00 step; and what it was asked,
/// when (wall time).
fn limited_views(
    wall: impl Fn() -> i64 + Send + Sync + 'static,
    retry_after: Vec<Option<&'static str>>,
) -> (
    impl FnMut(String) -> super::funding::FetchFuture + Send,
    Fetches,
) {
    let fetches = Fetches::default();
    let log = std::sync::Arc::clone(&fetches);
    let mut limited = retry_after.into_iter();
    let fetch = move |symbol: String| -> super::funding::FetchFuture {
        log.lock().unwrap().push((symbol.clone(), wall()));
        let fetched = match limited.next() {
            Some(raw) => Fetched::RateLimited(raw.map(str::to_owned)),
            None => Fetched::Anchor(parse_anchor(SOL_VIEW_AFTER.as_bytes(), &symbol).unwrap()),
        };
        Box::pin(async move { fetched })
    };
    (fetch, fetches)
}

fn hold_dir(name: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("phoenix_poller_hold_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A `Retry-After` past the 15-minute cap holds the poller for the cap (and
/// says so in the log); an HTTP date holds it until that date; an
/// unreadable one waits the policy's back-off. Each hold is saved, for a
/// restart, before the poller waits.
#[tokio::test(start_paused = true)]
async fn a_long_dated_or_unreadable_retry_after_holds_the_poller() {
    let wall = paused_wall(MID_EIGHT);
    let dir = hold_dir("long");
    let saved = super::rest_hold::SavedHold::at(&dir);
    // Asked at 08:45:00, 900 s in; the date is 90 s after that.
    let (fetch, fetches) = limited_views(
        wall,
        vec![
            Some("7200"),
            Some("Fri, 18 Dec 2026 08:46:30 GMT"),
            Some("soon"),
        ],
    );
    let mut poller = spawn_poller_saving(fetch, &["SOL"], quick_policy(), wall, saved);
    run_for(1_000).await;
    let file = std::fs::read_to_string(dir.join(super::rest_hold::HOLD_FILE)).unwrap();
    assert_eq!(file.trim(), (MID_EIGHT + 900 * NS).to_string());
    run_for(1_200_000).await;
    assert_eq!(
        offsets_ms(&fetches, MID_EIGHT),
        [0, 900_000, 990_000, 990_300],
        "capped at 900 s, then the date, then the 300 ms back-off"
    );
    assert_eq!(load(&poller.counters.rate_limited), 3);
    assert_eq!(drain(&mut poller.anchors), [NINE]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A hold saved before the poller starts (by a startup 429, or by a run
/// that ended inside one) holds its first request.
#[tokio::test(start_paused = true)]
async fn a_saved_hold_holds_the_pollers_first_request() {
    let wall = paused_wall(MID_EIGHT);
    let dir = hold_dir("saved");
    let saved = super::rest_hold::SavedHold::at(&dir);
    saved.save(MID_EIGHT + 90 * NS);
    let (fetch, fetches) = limited_views(wall, Vec::new());
    let mut poller = spawn_poller_saving(fetch, &["SOL"], quick_policy(), wall, saved);
    run_for(89_999).await;
    assert_eq!(count(&fetches), 0, "nothing before the saved hold ends");
    run_for(1_000).await;
    assert_eq!(offsets_ms(&fetches, MID_EIGHT), [90_000]);
    assert_eq!(drain(&mut poller.anchors), [NINE]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Over real HTTP, the poller reads a 429's `Retry-After` header, as whole
/// seconds or as an HTTP date, rather than its own 300 ms back-off.
#[test]
fn a_retry_after_header_holds_the_poller_over_http() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let after: JsonValue = serde_json::from_str(SOL_VIEW_AFTER).unwrap();
    // The poller's wall clock starts at 08:30:00 (see `start_poller`).
    let asked_twice = |asked: &std::sync::Mutex<Vec<std::time::Instant>>| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < deadline && asked.lock().unwrap().len() < 2 {
            std::thread::sleep(Duration::from_millis(10));
        }
        asked.lock().unwrap().len() >= 2
    };
    for header in [
        "retry-after: 1\r\n",
        "retry-after: Fri, 18 Dec 2026 08:30:02 GMT\r\n",
    ] {
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = std::sync::Arc::clone(&asked);
        let after = after.clone();
        let url = runtime.block_on(crate::test_env::serve_json_with_headers(
            move |target, _| {
                assert_eq!(target, "/v1/view/exchange/market/SOL");
                let mut log = log.lock().unwrap();
                log.push(std::time::Instant::now());
                if log.len() == 1 {
                    (429, header.to_owned(), json!({"error": "slow down"}))
                } else {
                    (200, String::new(), after.clone())
                }
            },
        ));
        let mut poller = start_poller(&runtime, url);
        assert!(asked_twice(&asked));
        std::thread::sleep(Duration::from_millis(100));
        let asked = asked.lock().unwrap();
        // Whole seconds, or a date with a second's resolution: well past
        // the 300 ms back-off either way.
        assert!(
            asked[1] - asked[0] >= Duration::from_millis(900),
            "asked again after {:?}",
            asked[1] - asked[0]
        );
        assert_eq!(load(&poller.counters.rate_limited), 1);
        assert_eq!(drain(&mut poller.anchors), [NINE]);
    }
}

// ---------------------------------------------------------------------------
// Stats frames without a slot or slotIndex
// ---------------------------------------------------------------------------

/// Feed `(seconds after 09:00, counter, slot, slotIndex)`, either key part
/// possibly missing, to a SOL tracker in one segment; every row.
fn feed_keys(
    tracker: &mut FundingTracker,
    entries: &[(i64, i64, Option<i64>, Option<i32>)],
) -> Vec<FundingRow> {
    let mut rows = Vec::new();
    for &(second, counter, slot, index) in entries {
        let mut entry = stats_entry(counter, 0, 0);
        (entry.slot, entry.slot_index) = (slot, index);
        rows.extend(
            tracker
                .on_stats(&entry, (NINE + second) * NS, NINE * NS)
                .unwrap(),
        );
    }
    rows
}

fn kinds_counters_chains(rows: &[FundingRow]) -> Vec<(RowKind, i64, Option<bool>)> {
    rows.iter()
        .map(|row| (row.kind, row.counter, row.chain_continues))
        .collect()
}

/// `marketStatsV2` may come without `slot` or `slotIndex` (Phoenix's SDK
/// marks both optional). Each part may be absent or null, 0 is an index,
/// and one that is present must still be an unsigned integer.
#[test]
fn stats_frames_parse_with_a_slot_or_index_absent_null_or_zero() {
    let (_, frame) = stats_frames().remove(0);
    let frame: JsonValue = serde_json::from_str(&frame).unwrap();
    let with = |edit: &dyn Fn(&mut serde_json::Map<String, JsonValue>)| {
        let mut frame = frame.clone();
        edit(frame.as_object_mut().unwrap());
        frame.to_string()
    };
    let slot = frame["slot"].as_u64().unwrap();
    let cases: [(String, (Option<i64>, Option<i32>)); 6] = [
        (
            with(&|_| {}),
            (
                Some(slot as i64),
                Some(frame["slotIndex"].as_i64().unwrap() as i32),
            ),
        ),
        (
            with(&|f| {
                f.remove("slotIndex");
            }),
            (Some(slot as i64), None),
        ),
        (
            with(&|f| {
                f.insert("slotIndex".into(), JsonValue::Null);
            }),
            (Some(slot as i64), None),
        ),
        (
            with(&|f| {
                f.insert("slotIndex".into(), json!(0));
            }),
            (Some(slot as i64), Some(0)),
        ),
        (
            with(&|f| {
                f.remove("slot");
            }),
            (None, Some(frame["slotIndex"].as_i64().unwrap() as i32)),
        ),
        (
            with(&|f| {
                f.remove("slot");
                f.insert("slotIndex".into(), JsonValue::Null);
            }),
            (None, None),
        ),
    ];
    for (text, expected) in cases {
        let stats = parse_stats(&text).unwrap();
        let entry = StatsEntry::read(&stats.stats[0], stats.slot, stats.slot_index).unwrap();
        assert_eq!((entry.slot, entry.slot_index), expected, "{text}");
    }
    for bad in [json!(-1), json!("abc"), json!(1.5), json!(true)] {
        for field in ["slot", "slotIndex"] {
            let text = with(&|f| {
                f.insert(field.into(), bad.clone());
            });
            assert!(parse_stats(&text).is_err(), "{field} {bad}");
        }
    }
}

/// A frame whose key cannot order it is taken in the order it came: a step
/// across frames without a slot or an index is written, a missing index in
/// the slot of a known one is never a conflict, and two same-slot frames
/// without an index are never duplicates.
#[test]
fn a_step_across_frames_without_a_slot_or_index_is_written() {
    use RowKind::{CumulativeStep, SegmentSeed};
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed_keys(
        &mut tracker,
        &[
            (0, 54_014, None, None),
            (1, 54_014, None, None),
            (2, 54_021, None, None),
        ],
    );
    assert_eq!(
        kinds_counters_chains(&rows),
        [
            (SegmentSeed, 54_014, Some(false)),
            (CumulativeStep, 54_021, Some(true))
        ]
    );
    assert_eq!(
        (rows[1].slot, rows[1].slot_index, rows[1].step),
        (None, None, Some(7))
    );
    assert_eq!(tracker.unkeyed(), [3, 3, 2]);

    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed_keys(
        &mut tracker,
        &[
            (0, 54_014, Some(100), Some(3)),
            (1, 54_021, Some(100), None),
            (2, 54_021, Some(101), Some(0)),
        ],
    );
    assert_eq!(
        kinds_counters_chains(&rows),
        [
            (SegmentSeed, 54_014, Some(false)),
            (CumulativeStep, 54_021, Some(true))
        ]
    );
    assert_eq!((rows[1].slot, rows[1].slot_index), (Some(100), None));
    assert_eq!((tracker.conflicts(), tracker.duplicates()), (0, 0));

    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    feed_keys(
        &mut tracker,
        &[(0, 54_014, Some(100), None), (1, 54_014, Some(100), None)],
    );
    assert_eq!((tracker.conflicts(), tracker.duplicates()), (0, 0));
    assert_eq!(tracker.unkeyed(), [0, 2, 1]);

    // A keyless frame between a keyed one and its lagging copy leaves the
    // key's counter: the copy is a duplicate, not a conflict.
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed_keys(
        &mut tracker,
        &[
            (0, 54_014, Some(100), Some(5)),
            (1, 54_021, None, None),
            (2, 54_014, Some(100), Some(5)),
            (3, 54_021, Some(101), Some(0)),
        ],
    );
    assert_eq!(
        kinds_counters_chains(&rows),
        [
            (SegmentSeed, 54_014, Some(false)),
            (CumulativeStep, 54_021, Some(true))
        ]
    );
    assert_eq!((tracker.conflicts(), tracker.duplicates()), (0, 1));

    // Stepping back is still caught where the slots tell.
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed_keys(
        &mut tracker,
        &[
            (0, 54_014, Some(100), None),
            (1, 54_021, Some(101), None),
            (2, 54_014, Some(100), None),
        ],
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(tracker.stepped_back(), 1);
}

/// Frames without a key still refresh the chain's clock: 40 s of them, one
/// a second with one counter, is no stall, and the step after is a payment.
#[test]
fn keyless_frames_with_one_counter_keep_the_chain_alive() {
    use RowKind::{CumulativeStep, SegmentSeed};
    for key in [(None, None), (Some(100), None)] {
        let mut tracker = FundingTracker::new("SOL", units("SOL"));
        let mut entries: Vec<_> = (0..40)
            .map(|second| (second, 54_014, key.0, key.1))
            .collect();
        entries.push((40, 54_021, key.0, key.1));
        let rows = feed_keys(&mut tracker, &entries);
        assert_eq!(
            kinds_counters_chains(&rows),
            [
                (SegmentSeed, 54_014, Some(false)),
                (CumulativeStep, 54_021, Some(true))
            ],
            "{key:?}"
        );
        assert_eq!((tracker.stalls(), tracker.duplicates()), (0, 0), "{key:?}");
        let read = read_hours(&rows);
        assert!(read.gaps.is_empty(), "{:?}", read.gaps);
        assert_eq!(read.unnamed, [7], "an observed payment no anchor names");
    }
}

/// A socket row without a slot or an index round-trips through Avro with
/// both null, and a reader still takes its seed for a socket row.
#[test]
fn a_row_without_a_slot_or_index_round_trips() {
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let rows = feed_keys(
        &mut tracker,
        &[(0, 54_014, None, None), (1, 54_021, Some(100), None)],
    );
    let mut writer = Writer::new(&schema, Vec::new());
    for row in &rows {
        writer.append(row.to_avro()).unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let read: Vec<Value> = Reader::new(&bytes[..])
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let null = Value::Union(0, Box::new(Value::Null));
    assert_eq!(record_field(&read[0], "slot"), &null);
    assert_eq!(record_field(&read[0], "slotIndex"), &null);
    assert_eq!(
        record_field(&read[1], "slot"),
        &Value::Union(1, Box::new(Value::Long(100)))
    );
    let back: Vec<FundingRow> = read.iter().map(row_from_avro).collect();
    assert_eq!(back, rows);
    assert!(read_hours(&back).gaps.is_empty());
}

/// Funding files written before `slot` and `slotIndex` could be null hold
/// them as a plain long and int, and still read with today's schema: each
/// as the non-null branch, every other field unchanged.
#[test]
fn funding_files_from_before_a_nullable_slot_still_read() {
    let old_reader = Reader::new(ORCA_SEGMENT_1900).unwrap();
    let writer_schema = old_reader.writer_schema().canonical_form();
    assert!(
        writer_schema.contains(r#"{"name":"slot","type":"long"}"#)
            && writer_schema.contains(r#"{"name":"slotIndex","type":"int"}"#),
        "{writer_schema}"
    );
    let old: Vec<Value> = old_reader.map(Result::unwrap).collect();
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let new: Vec<Value> = Reader::with_schema(&schema, ORCA_SEGMENT_1900)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(new.len(), old.len());
    for (old, new) in old.iter().zip(&new) {
        let Value::Record(fields) = old else {
            panic!("{old:?}")
        };
        for (name, value) in fields {
            let expected = if name == "slot" || name == "slotIndex" {
                Value::Union(1, Box::new(value.clone()))
            } else {
                value.clone()
            };
            assert_eq!(record_field(new, name), &expected, "{name}");
        }
    }
}
