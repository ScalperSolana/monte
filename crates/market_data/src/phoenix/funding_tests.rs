//! The funding stream, on the frames and REST answers Phoenix sent across the
//! 09:00 UTC funding step of 2026-12-18.

use super::check::{Gap, HourRow, Interval, Read};
use super::funding::{
    Anchor, FundingRow, FundingTracker, RowKind, STALE_BEFORE_FRAME_NS, StatsEntry, parse_anchor,
    parse_counter, parse_stats, price_ticks,
};
use super::funding_test_support::{
    EIGHT, NINE, NS, Seen, anchors_after_the_socket_stopped, four_hours,
    offsetting_across_an_outage, offsetting_within_an_hour, only_anchors, partly_named_hour,
    paused_across_nine, recorder_outage, repeated_counter, rest_missed_hour, restart_across_nine,
    revisited_counter, step_near_nine, two_hour_outage, unanchored_step, zero_hour,
};
use super::tests::units;
use apache_avro::types::Value;
use apache_avro::{Reader, Schema, Writer};
use serde_json::{Value as JsonValue, json};

/// The `marketStatsV2` ack, then every `marketStatsV2` frame from 08:59:54 to
/// 09:00:04 UTC (SOL, BTC, ETH), each with its local receive time `w`, from
/// a recording of `wss://perp-api.phoenix.trade/v1/ws`.
const BOUNDARY: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/boundary-0900.jsonl");
/// `GET /v1/view/exchange/market/{SOL,BTC}` at 08:59:53 and 09:00:06 UTC.
const SOL_VIEW_BEFORE: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-SOL-0859.json");
pub(super) const SOL_VIEW_AFTER: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-SOL-0900.json");
const BTC_VIEW_BEFORE: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-BTC-0859.json");
const BTC_VIEW_AFTER: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/market-view-BTC-0900.json");
/// Phoenix's settled 09:00 hour: `/v1/funding/overview` (the points stamped
/// 09:00) and `/v1/funding/{symbol}/rates`, fetched at 09:02 UTC.
const SETTLED: &str = include_str!("../../../../tests/fixtures/phoenix/funding/settled-0900.json");

/// ETH's 05:00 UTC step of 2026-12-19, on a socket of its own: the ack of a
/// `marketStatsV2` subscription for ETH alone, then every frame from
/// 04:59:54 to 05:00:04 UTC, each with its local receive time `w`.
pub(super) const ETH_BOUNDARY: &str =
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

/// A recorded ORCA segment from 19:00 to 19:15 UTC on 2026-12-18 with
/// a seed, the 19:00 step of -8 and an anchor naming 19:00.
const ORCA_SEGMENT_1900: &[u8] =
    include_bytes!("../../../../tests/fixtures/phoenix/funding/orca-1900-segment.avro");
/// Phoenix's settled 19:00 hour for ORCA: the `/v1/funding/overview` point
/// stamped 19:00, fetched at 20:05 UTC. No `/rates` was recorded for it.
const ORCA_SETTLED_1900: &str =
    include_str!("../../../../tests/fixtures/phoenix/funding/settled-orca-1900.json");

const FUNDING_SCHEMA: &str = include_str!("../../schemas/phoenix_funding.avsc");

const MARKETS: [&str; 3] = ["SOL", "BTC", "ETH"];
/// The receive time of the first frame after the step.
const STEP_FRAME_NS: i64 = 1_797_584_402_095_070_879;
const SEGMENT: i64 = 1_797_583_500_000_000_000;
/// The receive time of ETH's first frame after its 05:00 step, and the
/// quarter-hour segment the 05:00 recording falls in.
const ETH_STEP_FRAME_NS: i64 = 1_797_656_402_329_568_715;
const ETH_SEGMENT: i64 = 1_797_656_400_000_000_000 - 900_000_000_000;

pub(super) fn stats_frames() -> Vec<(i64, String)> {
    stats_frames_in(BOUNDARY)
}

/// Preserve each frame's exact price and counter text. The first line
/// acknowledges the subscription and is not a statistics update.
pub(super) fn stats_frames_in(recording: &str) -> Vec<(i64, String)> {
    recording
        .lines()
        .filter(|line| !line.is_empty())
        .filter_map(|line| {
            let outer: JsonValue = serde_json::from_str(line).unwrap();
            let text = outer["d"].as_str().unwrap();
            let frame: JsonValue = serde_json::from_str(text).unwrap();
            match frame["channel"].as_str().unwrap() {
                "subscriptionStatus" => None,
                "marketStatsV2" => Some((outer["w"].as_i64().unwrap(), text.to_owned())),
                other => panic!("unexpected fixture channel {other}"),
            }
        })
        .collect()
}

pub(super) fn entries(text: &str) -> Vec<(String, StatsEntry)> {
    let stats = parse_stats(text).unwrap();
    stats
        .entries()
        .map(Result::unwrap)
        .map(|wire| {
            (
                wire.symbol.to_string(),
                StatsEntry::read(&wire, stats.slot, stats.slot_index).unwrap(),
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
/// tie direction is unknown: no recorded hour has landed on a tie.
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
        .entries()
        .map(Result::unwrap)
        .find(|wire| &*wire.symbol == "SOL")
        .unwrap();
    assert!(StatsEntry::read(&sol, stats.slot, stats.slot_index).is_err());
    let missing = frame.replace(r#""cumulativeFundingQuoteLotsPerBaseLot":"54014","#, "");
    let stats = parse_stats(&missing).unwrap();
    let sol = stats
        .entries()
        .map(Result::unwrap)
        .find(|wire| &*wire.symbol == "SOL")
        .unwrap();
    assert!(StatsEntry::read(&sol, stats.slot, stats.slot_index).is_err());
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

fn record_field<'a>(record: &'a Value, name: &str) -> &'a Value {
    let Value::Record(fields) = record else {
        panic!("not a record: {record:?}")
    };
    &fields.iter().find(|(field, _)| field == name).unwrap().1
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
/// known (no recorded hour landed on a tie), so this is the helper's own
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

/// Read rows the recorder wrote by the documented rule: the library's
/// reader ([`super::check::read_hours`]) on each row's [`HourRow`] view.
fn read_hours(rows: &[FundingRow]) -> Read {
    let rows: Vec<HourRow> = rows.iter().map(HourRow::from).collect();
    super::check::read_hours(&rows)
}

/// Whether a row the recorder wrote came from the socket, by the library's
/// rule ([`super::check::from_socket`]).
fn from_socket(row: &FundingRow) -> bool {
    super::check::from_socket(&HourRow::from(row))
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
    let rows = four_hours();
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
    let rows = two_hour_outage();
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
    let rows = recorder_outage();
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
    let rows = unanchored_step();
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
    let rows = repeated_counter();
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
    let rows = revisited_counter();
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
    let rows = rest_missed_hour();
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
    read_hours(&super::funding_test_support::old_counter_at_nine(nine))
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
    let read = read_hours(&partly_named_hour());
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
        let rows = step_near_nine(step_second);
        let read = read_hours(&rows);
        assert_eq!(
            intervals(&read),
            [(EIGHT, Interval::Unknown), (NINE, expected)],
            "{rows:#?}"
        );
        assert_eq!(read.unnamed, unnamed);
    }
}

/// A 25 s pause and a 32 s stall across the 09:00 rotation, with the counter
/// unchanged and REST naming 09:00 at 09:00:20, write the same seed at the
/// same time with the same counter; only `chainContinues` tells them apart.
/// After the pause the hour is a confirmed zero; after the stall it is
/// unknown, inside a gap of total 0.
#[test]
fn a_zero_needs_joined_socket_rows_across_the_settlement() {
    let scenario = paused_across_nine;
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
    let read_with = |anchor_ms: i64, until: i64| {
        let rows = zero_hour(anchor_ms, until);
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
    let rows = offsetting_across_an_outage();
    let read = read_hours(&rows);
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.intervals[&(NINE + 3_600)], Interval::Unknown);
    assert_eq!(read.gaps, [gap(54_014, 54_014, &[NINE, NINE + 3_600])]);

    let rows = offsetting_within_an_hour();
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
    let only_anchors = only_anchors();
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
    let read = read_hours(&anchors_after_the_socket_stopped());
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
        let rows = restart_across_nine(after);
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
        let wire = stats.entries().next().unwrap().unwrap();
        let entry = StatsEntry::read(&wire, stats.slot, stats.slot_index).unwrap();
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
