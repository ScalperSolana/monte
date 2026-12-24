//! Funding segments missing from an archive: the archive reader, the
//! funding checker and the research reader all read the rows on either side
//! of a hole in the files as a gap, never as joined, even when the counters
//! on either side match and the later seed says its chain continues (it
//! continued from rows that are no longer there).

use super::funding::{FundingReader, Knowledge, ReadOptions, Status, UnknownReason};
use super::pnl::{EligibleRule, Incomplete, PositionTimeline, funding_pnl};
use super::source_tests::{FUNDING_SCHEMA, live_headers, scratch, write_segment};
use crate::phoenix::archive::{Archive, Segments};
use crate::phoenix::check::funding::{MarketRows, Options, Overview, check};
use crate::phoenix::check::{Gap, Interval, RowKind, read_hours};
use crate::phoenix::funding::FundingRow;
use crate::phoenix::funding::reading::Reading;
use crate::phoenix::funding_test_support::{EIGHT, NINE, NS, Seen, every_second, record_scenario};
use crate::phoenix::stream_writer::StreamRow;
use std::path::Path;

const HOUR: i64 = 3_600;
const TEN: i64 = NINE + HOUR;
const ELEVEN: i64 = NINE + 2 * HOUR;
const TWELVE: i64 = NINE + 3 * HOUR;

/// The recorder's anchor fetches: 5 s after every quarter hour from 08:00
/// to `until_s` seconds past 08:00, each naming the hour it falls in with
/// `counter` at that time, except while the recorder is down.
fn quarter_hour_anchors(
    until_s: i64,
    down: (i64, i64),
    counter: impl Fn(i64) -> i64,
) -> Vec<(i64, Seen)> {
    (0..=until_s / 900)
        .map(|quarter| quarter * 900 + 5)
        .filter(|second| !(down.0..down.1).contains(second))
        .map(|second| {
            (
                second * 1_000,
                Seen::Anchor(EIGHT + second / HOUR * HOUR, counter(second)),
            )
        })
        .collect()
}

/// Write `rows` into the segment files `windows` (Unix ns, start included,
/// stop excluded), as the recorder names them, leaving out the files whose
/// start is in `missing`.
fn write_files(root: &Path, rows: &[FundingRow], windows: &[(i64, i64)], missing: &[i64]) {
    for &(start, stop) in windows {
        let values: Vec<_> = rows
            .iter()
            .filter(|row| (start..stop).contains(&row.received_ns))
            .map(StreamRow::to_avro)
            .collect();
        assert!(!values.is_empty(), "the recorder writes no empty segment");
        if !missing.contains(&start) {
            write_segment(
                root,
                "funding",
                (start, Some(stop)),
                FUNDING_SCHEMA,
                &live_headers("funding"),
                values,
            );
        }
    }
}

/// The quarter-hour windows (Unix ns) from the one holding `from_s` to the
/// one holding `to_s - 1`, in seconds past 08:00.
fn quarters(from_s: i64, to_s: i64) -> Vec<(i64, i64)> {
    (from_s / 900..(to_s + 899) / 900)
        .map(|quarter| {
            let start = (EIGHT + quarter * 900) * NS;
            (start, start + 900 * NS)
        })
        .collect()
}

/// +7 at 09:00 and -7 at 10:00, the socket and the recorder running from
/// 08:00 to 11:20 without a break: a seed every quarter hour, joined.
fn offsetting_hours() -> Vec<FundingRow> {
    let counter = |second: i64| match second {
        s if s < HOUR + 2 => 100,
        s if s < 2 * HOUR + 2 => 107,
        _ => 100,
    };
    let mut seen = quarter_hour_anchors(3 * HOUR + 1_200, (0, 0), counter);
    seen.extend(every_second(0, 3 * HOUR + 1_199, counter));
    record_scenario(EIGHT, seen)
}

/// What each of the three readers says about the hour `hour_s` of the
/// archive under `root`: the rows read by the documented rule, the funding
/// checker's line and the research reader's final view, as one status name
/// (`observed`, `confirmed_zero`, `unknown:<reason>`).
fn three_readings(root: &Path, hour_s: i64) -> [String; 3] {
    let archive = Archive::open(root).unwrap();
    let rows = archive
        .funding_rows("SOLUSDCP", Segments::Finalized)
        .unwrap();
    let read = read_hours(&rows);
    let from_rows = match read.intervals.get(&hour_s) {
        Some(Interval::Observed(_)) => "observed".to_owned(),
        Some(Interval::ConfirmedZero) => "confirmed_zero".to_owned(),
        Some(Interval::Unknown) if read.gaps.iter().any(|gap| gap.intervals.contains(&hour_s)) => {
            "unknown:inside_gap".to_owned()
        }
        other => format!("{other:?}"),
    };
    let market = MarketRows::from_archive(&archive, "SOLUSDCP", Segments::Finalized).unwrap();
    assert_eq!(market.rows, rows, "the checker reads the archive's rows");
    let report = check(
        &[market],
        &Overview::default(),
        &Default::default(),
        &Options::default(),
    );
    let line = report.markets[0]
        .hours
        .iter()
        .find(|line| line.hour == hour_s)
        .map(|line| match &line.reading {
            Reading::Observed { .. } => "observed".to_owned(),
            Reading::ConfirmedZero => "confirmed_zero".to_owned(),
            Reading::Unknown { reason } => format!("unknown:{}", reason.name()),
            Reading::Unsupported => "unsupported".to_owned(),
        })
        .unwrap_or_else(|| "not listed".to_owned());
    let reader = FundingReader::open(root, "SOL", ReadOptions::default()).unwrap();
    assert_eq!(reader.rows(), rows.as_slice(), "the research reader too");
    let status = match reader.final_view().hour(hour_s).map(|hour| &hour.status) {
        Some(Status::Unknown(reason)) => format!("unknown:{}", reason.name()),
        Some(other) => other.name().to_owned(),
        None => "not listed".to_owned(),
    };
    [from_rows, line, status]
}

fn all(reading: &str) -> [String; 3] {
    [reading.to_owned(), reading.to_owned(), reading.to_owned()]
}

/// A long of 10 lots from 08:00 to 12:00.
fn long_ten() -> PositionTimeline {
    PositionTimeline {
        changes: vec![(EIGHT * NS, 10)],
        known_from_ns: EIGHT * NS,
        known_to_ns: TWELVE * NS,
    }
}

/// With every file there, the archive is one run: 09:00 and 10:00 are
/// observed (+7, -7) and 11:00 is a genuine zero, in all three readers, and
/// the long's P&L over them is complete.
#[test]
fn a_continuous_archive_keeps_its_zero_and_its_payments() {
    let root = scratch("continuous_offsetting");
    let rows = offsetting_hours();
    write_files(&root, &rows, &quarters(0, 3 * HOUR + 1_200), &[]);
    assert_eq!(three_readings(&root, NINE), all("observed"));
    assert_eq!(three_readings(&root, TEN), all("observed"));
    assert_eq!(three_readings(&root, ELEVEN), all("confirmed_zero"));
    let reader = FundingReader::open(&root, "SOL", ReadOptions::default()).unwrap();
    assert!(reader.coverage().gaps.is_empty());
    assert_eq!(
        reader
            .final_view()
            .hour(TEN)
            .unwrap()
            .step_quote_lots_per_base_lot,
        Some(-7)
    );
    let pnl = funding_pnl(
        &reader,
        Knowledge::Final,
        &long_ten(),
        EligibleRule::default(),
    );
    let paid: Vec<_> = pnl
        .payments
        .iter()
        .filter(|payment| [NINE, TEN, ELEVEN].contains(&payment.hour_s))
        .map(|payment| (payment.hour_s, payment.cash_quote_lots))
        .collect();
    assert_eq!(
        paid,
        [(NINE, Some(-70)), (TEN, Some(70)), (ELEVEN, Some(0))]
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The files from 08:45 to 10:15 are missing. They held +7 at 09:00 and -7
/// at 10:00, so the last row before them and the seed after them both show
/// 100, and the seed (written at a rotation) says its chain continues. Equal
/// counters prove nothing about the settlements in between: the hole is a
/// gap of total 0 holding 09:00 and 10:00, each unknown in all three
/// readers (10:00 is no zero, though anchors after the hole name it), and
/// the long's P&L is incomplete for both. 11:00, after the hole, stays a
/// genuine zero.
#[test]
fn a_missing_stretch_with_offsetting_payments_is_no_zero() {
    let root = scratch("missing_offsetting");
    let rows = offsetting_hours();
    let hole = [2_700, 3_600, 4_500, 5_400, 6_300, 7_200]
        .map(|second| (EIGHT + second) * NS)
        .to_vec();
    write_files(&root, &rows, &quarters(0, 3 * HOUR + 1_200), &hole);
    assert_eq!(three_readings(&root, TEN), all("unknown:inside_gap"));
    let archive = Archive::open(&root).unwrap();
    let read = read_hours(
        &archive
            .funding_rows("SOLUSDCP", Segments::Finalized)
            .unwrap(),
    );
    assert_eq!(
        read.gaps,
        [Gap {
            from: 100,
            to: 100,
            total: 0,
            intervals: vec![NINE, TEN],
        }]
    );
    assert_eq!(three_readings(&root, NINE), all("unknown:inside_gap"));
    assert_eq!(three_readings(&root, ELEVEN), all("confirmed_zero"));

    let reader = FundingReader::open(&root, "SOL", ReadOptions::default()).unwrap();
    let pnl = funding_pnl(
        &reader,
        Knowledge::Final,
        &long_ten(),
        EligibleRule::default(),
    );
    assert!(!pnl.complete);
    for hour in [NINE, TEN] {
        assert!(pnl.incomplete_hours.contains(&hour), "{pnl:#?}");
        let payment = pnl
            .payments
            .iter()
            .find(|payment| payment.hour_s == hour)
            .unwrap();
        assert_eq!(
            payment.incomplete,
            Some(Incomplete::Settlement(UnknownReason::InsideGap))
        );
        assert_eq!(payment.cash_quote_lots, None);
    }
    // As known at any time after the hole, 10:00 is never a zero.
    for (at, hour) in reader.revisions(TEN) {
        assert_ne!(hour.status, Status::ConfirmedZero, "as of {at}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The recorder stops at 09:59:50 and is back at 10:00:10, missing +7 at
/// 10:00; it then sees -7 at 11:00. The new run's files up to 11:15 are
/// missing, so the first row after the hole is the new run's 11:15 seed,
/// written at a rotation (its chain continues) at 100, the counter of the
/// old run's last row. The hole is a gap holding 10:00 and 11:00, each
/// unknown, and 11:00 is no zero; 09:00, before it, stays a genuine zero.
#[test]
fn a_missing_restart_is_a_gap_though_the_next_seed_continues() {
    let root = scratch("missing_restart");
    let counter = |second: i64| match second {
        s if s < 2 * HOUR + 2 => 100,
        s if s < 3 * HOUR + 2 => 107,
        _ => 100,
    };
    let down = (2 * HOUR - 10, 2 * HOUR + 10);
    let mut seen = quarter_hour_anchors(4 * HOUR - 1, down, counter);
    // The new run's first anchor, once its subscriptions are acked.
    seen.push((
        (2 * HOUR + 20) * 1_000,
        Seen::Anchor(TEN, counter(2 * HOUR + 20)),
    ));
    seen.extend(every_second(0, down.0 - 1, counter));
    seen.push((down.0 * 1_000 + 5_000, Seen::Restart));
    seen.extend(every_second(down.1, 4 * HOUR - 1, counter));
    let rows = record_scenario(EIGHT, seen);
    // The new run's first socket row is a seed that starts a new chain.
    let restart_seed = rows
        .iter()
        .find(|row| row.received_ns > (EIGHT + down.0) * NS && row.kind == RowKind::SegmentSeed)
        .unwrap();
    assert_eq!(restart_seed.chain_continues, Some(false));
    // The old run's last file stops where its feed did; the new run's
    // first starts where the run did.
    let old_stop = (EIGHT + down.0) * NS;
    let new_start = (EIGHT + down.1) * NS;
    let mut windows = quarters(0, 2 * HOUR - 900);
    windows.push(((EIGHT + 2 * HOUR - 900) * NS, old_stop));
    windows.push((new_start, TEN * NS + 900 * NS));
    windows.extend(quarters(2 * HOUR + 900, 4 * HOUR));
    let missing: Vec<i64> = [new_start]
        .into_iter()
        .chain(
            [2 * HOUR + 900, 2 * HOUR + 1_800, 2 * HOUR + 2_700, 3 * HOUR]
                .map(|second| (EIGHT + second) * NS),
        )
        .collect();
    write_files(&root, &rows, &windows, &missing);
    let first_after = rows
        .iter()
        .find(|row| row.received_ns >= (ELEVEN + 900) * NS)
        .unwrap();
    assert_eq!(
        (
            first_after.kind,
            first_after.chain_continues,
            first_after.counter
        ),
        (RowKind::SegmentSeed, Some(true), 100)
    );
    assert_eq!(three_readings(&root, ELEVEN), all("unknown:inside_gap"));
    assert_eq!(three_readings(&root, TEN), all("unknown:inside_gap"));
    assert_eq!(three_readings(&root, NINE), all("confirmed_zero"));
    let _ = std::fs::remove_dir_all(&root);
}

/// The first segment after a hole can open with an anchor (its seed is
/// then written from the anchor, at slot 0, and is no socket row), so the
/// first socket row after the hole can be a step whose previous counter is
/// the one the last row before the hole showed. That step does not join
/// those rows either: the change across the hole, the step's included, is
/// the gap's, and the hours in it are unknown.
#[test]
fn a_step_first_after_a_hole_does_not_join_across_it() {
    let root = scratch("missing_then_step");
    // +7 at 09:00 and -7 at 10:00 inside the hole, +5 at 11:00:00.5 as the
    // first frame of the 11:00 segment, whose first row is an anchor at
    // 11:00:00.1 still naming 10:00.
    let counter = |second: i64| match second {
        s if s < HOUR + 2 => 100,
        s if s < 2 * HOUR + 2 => 107,
        s if s < 3 * HOUR => 100,
        _ => 105,
    };
    let mut seen = quarter_hour_anchors(3 * HOUR + 1_200, (0, 0), counter);
    seen.push(((3 * HOUR) * 1_000 + 100, Seen::Anchor(TEN, 100)));
    seen.extend(every_second(0, 3 * HOUR + 1_199, counter));
    let rows = record_scenario(EIGHT, seen);
    let hole: Vec<i64> = (3..12)
        .map(|quarter| (EIGHT + quarter * 900) * NS)
        .collect();
    write_files(&root, &rows, &quarters(0, 3 * HOUR + 1_200), &hole);
    let archive = Archive::open(&root).unwrap();
    let read_rows = archive
        .funding_rows("SOLUSDCP", Segments::Finalized)
        .unwrap();
    let first_socket = read_rows
        .iter()
        .find(|row| row.received_ns >= ELEVEN * NS && crate::phoenix::check::from_socket(row))
        .unwrap();
    assert_eq!(
        (first_socket.kind, first_socket.previous),
        (RowKind::CumulativeStep, Some(100))
    );
    assert_eq!(three_readings(&root, TEN), all("unknown:inside_gap"));
    assert_eq!(three_readings(&root, ELEVEN), all("unknown:inside_gap"));
    let read = read_hours(&read_rows);
    assert_eq!(read.gaps.len(), 1, "{:?}", read.gaps);
    assert_eq!((read.gaps[0].from, read.gaps[0].to), (100, 105));
    let _ = std::fs::remove_dir_all(&root);
}
