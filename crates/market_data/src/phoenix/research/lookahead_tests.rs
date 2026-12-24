//! No lookahead: what the reader knows at a receive time is exactly what a
//! fresh reader of the rows received by then knows, at every cut, for every
//! scenario and for recorded rows, and each market keeps its own clock.

use super::funding::{FundingHour, FundingReader, Knowledge, Status, Window};
use super::source::Source;
use crate::phoenix::archive::funding_row;
use crate::phoenix::funding::hours::{HourRow, read_hours};
use crate::phoenix::funding::reading::{
    Reading, UnknownReason, hour_of, hour_reading, outside_rows,
};
use crate::phoenix::funding::{FundingRow, FundingTracker, parse_anchor};
use crate::phoenix::funding_test_support::{
    EIGHT, NINE, NS, Seen, every_second, record_market, scenarios,
};
use crate::phoenix::funding_tests::{
    ETH_BOUNDARY, SOL_VIEW_AFTER, entries, stats_frames, stats_frames_in,
};
use crate::phoenix::tests::units;
use apache_avro::Reader;
use std::collections::{BTreeMap, BTreeSet};

const ORCA_SEGMENT_1900: &[u8] =
    include_bytes!("../../../../../tests/fixtures/phoenix/funding/orca-1900-segment.avro");

pub(super) fn hour_rows(rows: &[FundingRow]) -> Vec<HourRow> {
    rows.iter().map(HourRow::from).collect()
}

/// The status a reading gives an hour.
fn status_of(reading: &Reading) -> Status {
    match reading {
        Reading::Observed { .. } => Status::Observed,
        Reading::ConfirmedZero => Status::ConfirmedZero,
        Reading::Unknown { reason } => Status::Unknown(*reason),
        Reading::Unsupported => Status::Unsupported {
            interval_seconds: None,
        },
    }
}

/// The status without the interval an unsupported hour gave.
fn plain(status: &Status) -> Status {
    match status {
        Status::Unsupported { .. } => Status::Unsupported {
            interval_seconds: None,
        },
        other => other.clone(),
    }
}

/// Nothing in `hour` comes from a row received after `t`.
fn assert_nothing_later(hour: &FundingHour, t: i64, name: &str) {
    for step in &hour.steps {
        assert!(
            step.received_ns <= t,
            "{name} at {t}: a later step {step:?}"
        );
    }
    assert!(
        hour.observed_ns.is_none_or(|ns| ns <= t),
        "{name} at {t}: {hour:?}"
    );
    assert!(
        hour.knowable_ns.is_none_or(|ns| ns <= t),
        "{name} at {t}: {hour:?}"
    );
}

/// The cuts to try: just before, at and just after each row's receive time,
/// and before the first.
fn cuts(rows: &[HourRow]) -> BTreeSet<i64> {
    let mut cuts: BTreeSet<i64> = rows
        .iter()
        .flat_map(|row| [row.received_ns - 1, row.received_ns, row.received_ns + 1])
        .collect();
    if let Some(first) = rows.first() {
        cuts.insert(first.received_ns - 3_600 * NS);
    }
    cuts
}

/// At every cut `t`, the reader's answer as of `t` equals a fresh reader's
/// final answer over only the rows received by `t`, hour for hour and
/// field for field (also inside a bounded window), and each hour's status
/// is the documented rule's on those rows read on their own.
pub(super) fn assert_prefix_reads(name: &str, symbol: &str, rows: &[HourRow]) {
    let reader = FundingReader::from_rows(symbol, rows.to_vec(), Source::Synthetic).unwrap();
    let span = rows.first().zip(rows.last());
    let window = span.map(|(first, last)| Window {
        from_s: Some(hour_of(first.received_ns / NS) - 3_600),
        to_s: Some(hour_of(last.received_ns / NS) + 7_200),
    });
    for t in cuts(rows) {
        let prefix: Vec<HourRow> = rows
            .iter()
            .filter(|row| row.received_ns <= t)
            .cloned()
            .collect();
        let fresh = FundingReader::from_rows(symbol, prefix.clone(), Source::Synthetic).unwrap();
        let known = reader.as_of(t);
        assert_eq!(known.knowledge, Knowledge::AsOf(t));
        assert_eq!(known.hours, fresh.final_view().hours, "{name} at {t}");
        if let Some(window) = window {
            assert_eq!(
                reader.view(Knowledge::AsOf(t), window).hours,
                fresh.view(Knowledge::Final, window).hours,
                "{name} at {t}, in a window"
            );
        }
        // The rule on the prefix, read on its own.
        let read = read_hours(&prefix);
        let mut starts: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for start in read.intervals.keys() {
            starts.entry(hour_of(*start)).or_default().push(*start);
        }
        for hour in &known.hours {
            assert_nothing_later(hour, t, name);
            let expected = match starts.get(&hour.hour_s) {
                Some(starts) => status_of(&hour_reading(&read, starts).0),
                None => {
                    let (first, last) =
                        (prefix[0].received_ns, prefix[prefix.len() - 1].received_ns);
                    Status::Unknown(if outside_rows(hour.hour_s, first, last) {
                        UnknownReason::NotRecorded
                    } else {
                        UnknownReason::NotNamed
                    })
                }
            };
            assert_eq!(plain(&hour.status), expected, "{name} at {t}: {hour:?}");
        }
        // Every hour the rule names is listed, unknown ones too.
        let listed: BTreeSet<i64> = known.hours.iter().map(|hour| hour.hour_s).collect();
        for hour in starts.keys() {
            assert!(listed.contains(hour), "{name} at {t}: {hour} not listed");
        }
    }
}

#[test]
fn as_of_is_reading_the_prefix_at_every_cut() {
    for (name, rows) in scenarios() {
        assert_prefix_reads(&name, "SOL", &hour_rows(&rows));
    }
}

/// ORCA's recorded 19:00 segment of 18 December 2026, decoded by the
/// archive reader.
#[test]
fn a_recorded_segment_reads_as_its_prefixes_at_every_cut() {
    let rows: Vec<HourRow> = Reader::new(ORCA_SEGMENT_1900)
        .unwrap()
        .map(|value| funding_row(&value.unwrap()).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    assert_prefix_reads("ORCA 19:00", "ORCA", &rows);
    let reader = FundingReader::from_rows("ORCA", rows.clone(), Source::Synthetic).unwrap();
    let hour = reader.final_view().hour(1_797_620_400).cloned().unwrap();
    // The segment has no row after the step proving the hour's anchor
    // came in time, and none before the seed: as recorded, the step is
    // observed (-8) once its anchor names it, and not before.
    assert_eq!(hour.status, Status::Observed);
    assert_eq!(hour.step_quote_lots_per_base_lot, Some(-8));
    assert_eq!(hour.knowable_ns, Some(rows[2].received_ns));
    assert_eq!(hour.observed_ns, Some(rows[1].received_ns));
    let before = reader.hour(1_797_620_400, Knowledge::AsOf(rows[2].received_ns - 1));
    assert_eq!(before.status, Status::Unknown(UnknownReason::UnnamedStep));
}

/// The recorded stats frames across 09:00 on 18 December (SOL, BTC, ETH)
/// and across ETH's 05:00 on 19 December, fed to the recorder's tracker,
/// with SOL's market view after 09:00 as an anchor.
#[test]
fn recorded_frames_read_as_their_prefixes_at_every_cut() {
    let segment_of = |received_ns: i64| received_ns - received_ns.rem_euclid(900 * NS);
    for (capture, frames) in [
        ("09:00", stats_frames()),
        ("ETH 05:00", stats_frames_in(ETH_BOUNDARY)),
    ] {
        let mut by_symbol: BTreeMap<String, (FundingTracker, Vec<FundingRow>)> = BTreeMap::new();
        for (received_ns, text) in &frames {
            for (symbol, entry) in entries(text) {
                let (tracker, rows) = by_symbol
                    .entry(symbol.clone())
                    .or_insert_with(|| (FundingTracker::new(&symbol, units(&symbol)), Vec::new()));
                rows.extend(
                    tracker
                        .on_stats(&entry, *received_ns, segment_of(*received_ns))
                        .unwrap(),
                );
            }
        }
        if capture == "09:00" {
            let (tracker, rows) = by_symbol.get_mut("SOL").unwrap();
            let anchor = parse_anchor(SOL_VIEW_AFTER.as_bytes(), "SOL").unwrap();
            let at = rows.last().unwrap().received_ns + 2 * NS;
            rows.extend(tracker.on_anchor(anchor, at, segment_of(at)));
        }
        assert!(!by_symbol.is_empty());
        for (symbol, (_, rows)) in &by_symbol {
            assert_prefix_reads(&format!("{capture} {symbol}"), symbol, &hour_rows(rows));
        }
    }
}

/// SOL and GOLD around 09:00: GOLD's interval starts at 09:00:07, its own
/// clock, and SOL's anchor comes 10 s after GOLD's. Read on their own, the
/// two markets' answers at every cut of both markets' rows are the same as
/// each market's answers at its own cuts: no market's rows move another's
/// answers, and the rows of two markets are never one reader's.
#[test]
fn markets_keep_their_own_clocks() {
    let counter = |second: i64| if second < 3_602 { 100 } else { 107 };
    let mut gold_seen = every_second(2_640, 4_800, counter);
    gold_seen.push((3_000_000, Seen::Anchor(EIGHT + 7, 100)));
    gold_seen.push((3_610_000, Seen::Anchor(NINE + 7, 107)));
    let mut sol_seen = every_second(2_641, 4_800, counter);
    sol_seen.push((3_000_000, Seen::Anchor(EIGHT, 100)));
    sol_seen.push((3_620_000, Seen::Anchor(NINE, 107)));
    let gold = hour_rows(&record_market(EIGHT, "GOLD", gold_seen));
    let sol = hour_rows(&record_market(EIGHT, "SOL", sol_seen));
    let mut joint: Vec<HourRow> = gold.iter().chain(&sol).cloned().collect();
    joint.sort_by_key(|row| row.received_ns);
    let error = FundingReader::from_rows("SOL", joint.clone(), Source::Synthetic).unwrap_err();
    assert!(format!("{error}").contains("GOLD's, not SOL's"), "{error}");
    for (symbol, own) in [("GOLD", &gold), ("SOL", &sol)] {
        let alone = FundingReader::from_rows(symbol, own.clone(), Source::Synthetic).unwrap();
        let taken: Vec<HourRow> = joint
            .iter()
            .filter(|row| row.symbol == symbol)
            .cloned()
            .collect();
        let from_joint = FundingReader::from_rows(symbol, taken, Source::Synthetic).unwrap();
        for t in cuts(&joint) {
            assert_eq!(alone.as_of(t), from_joint.as_of(t), "{symbol} at {t}");
            // Between its own rows a market's answers do not change.
            let own_before = own.iter().rev().find(|row| row.received_ns <= t);
            if let Some(row) = own_before {
                assert_eq!(
                    alone.as_of(t).hours,
                    alone.as_of(row.received_ns).hours,
                    "{symbol} at {t}"
                );
            }
        }
        assert_prefix_reads(symbol, symbol, own);
    }
    let gold = FundingReader::from_rows("GOLD", gold, Source::Synthetic).unwrap();
    let nine = gold.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(nine.interval_start_s, NINE + 7);
    assert_eq!(nine.hour_s, NINE);
    assert_eq!(nine.status, Status::Observed);
    assert_eq!(nine.step_quote_lots_per_base_lot, Some(7));
    let sol = FundingReader::from_rows("SOL", sol, Source::Synthetic).unwrap();
    let nine = sol.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(
        (nine.interval_start_s, nine.status),
        (NINE, Status::Observed)
    );
}
