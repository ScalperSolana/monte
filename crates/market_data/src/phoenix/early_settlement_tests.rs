//! A payment can be received up to a minute before the hour that names it,
//! so a break in the socket rows inside that minute may have hidden the
//! hour's payment: the hour is unknown, inside the gap, never a zero. A
//! break that ends before the minute leaves the hour as it was.

use super::check::funding::{MarketRows, Options, Overview, check};
use super::check::{Gap, HourRow, Interval, NAMING_LEAD_NS, read_hours};
use super::funding::FundingRow;
use super::funding::reading::Reading;
use super::funding_test_support::{EIGHT, NINE, NS, Seen, record_scenario};
use super::research::funding::{FundingReader, Knowledge, Status, UnknownReason};
use super::research::source::Source;

const TEN: i64 = NINE + 3_600;
/// 09:00 in ms past 08:00, the scenarios' clock.
const NINE_MS: i64 = 3_600_000;
const FLAT: i64 = 54_014;

/// A stats frame every second from `from_ms` while before `to_ms`, the
/// counter `counter(ms)`.
fn frames(from_ms: i64, to_ms: i64, counter: impl Fn(i64) -> i64) -> Vec<(i64, Seen)> {
    (from_ms..to_ms)
        .step_by(1_000)
        .map(|ms| (ms, Seen::Frame(counter(ms))))
        .collect()
}

/// Frames from 08:44 until `stop_ms`, the recorder down until `back_ms`,
/// then frames until 10:20; the counter is 54,014 before the outage and
/// `after` from it on (54,021 when the 09:00 payment came, early, while the
/// recorder was down). Anchors name 08:00 at 08:50, 09:00 at 09:00:05 and
/// 09:15, and 10:00 (no step) at 10:00:05.
fn outage_before_nine(stop_ms: i64, back_ms: i64, after: i64) -> Vec<FundingRow> {
    let mut seen = frames(2_640_500, stop_ms, |_| FLAT);
    seen.push((stop_ms, Seen::Restart));
    seen.extend(frames(back_ms, 8_400_000, |_| after));
    seen.extend([
        (3_000_000, Seen::Anchor(EIGHT, FLAT)),
        (NINE_MS + 5_000, Seen::Anchor(NINE, after)),
        (NINE_MS + 900_000, Seen::Anchor(NINE, after)),
        (2 * NINE_MS + 5_000, Seen::Anchor(TEN, after)),
    ]);
    record_scenario(EIGHT, seen)
}

fn gap(from: i64, to: i64, starts: &[i64]) -> Gap {
    Gap {
        from,
        to,
        total: to - from,
        intervals: starts.to_vec(),
    }
}

fn hour_rows(rows: &[FundingRow]) -> Vec<HourRow> {
    rows.iter().map(HourRow::from).collect()
}

/// The funding checker's reading of the hour `hour_s`.
fn checked(rows: &[FundingRow], hour_s: i64) -> Reading {
    let market = MarketRows {
        market: "SOLUSDCP".to_owned(),
        venue_symbols: vec!["SOL".to_owned()],
        rows: hour_rows(rows),
    };
    let report = check(
        &[market],
        &Overview::default(),
        &Default::default(),
        &Options::default(),
    );
    report.markets[0]
        .hours
        .iter()
        .find(|line| line.hour == hour_s)
        .unwrap()
        .reading
        .clone()
}

/// The recorder is down from 08:59:20 to 08:59:50, inside the minute in
/// which 09:00's payment may already arrive. Whether or not the counter
/// moved while it was down, 09:00 is unknown, inside the gap, in the rows,
/// in the funding checker and in the research reader, as known at any time;
/// 10:00, a zero the socket ran across, stays one.
#[test]
fn an_outage_in_the_minute_before_the_hour_leaves_it_unknown() {
    for after in [FLAT, FLAT + 7] {
        let rows = outage_before_nine(NINE_MS - 40_000, NINE_MS - 10_000, after);
        let read = read_hours(&hour_rows(&rows));
        assert_eq!(read.intervals[&NINE], Interval::Unknown, "after {after}");
        assert_eq!(read.gaps, [gap(FLAT, after, &[NINE])]);
        assert!(!read.zero_proofs.contains_key(&NINE));
        assert_eq!(read.intervals[&TEN], Interval::ConfirmedZero);
        assert_eq!(
            checked(&rows, NINE),
            Reading::Unknown {
                reason: UnknownReason::InsideGap
            }
        );
        assert_eq!(checked(&rows, TEN), Reading::ConfirmedZero);
        let reader = FundingReader::from_rows("SOL", hour_rows(&rows), Source::Synthetic).unwrap();
        assert_eq!(
            reader.final_view().hour(NINE).unwrap().status,
            Status::Unknown(UnknownReason::InsideGap)
        );
        let revisions = reader.revisions(NINE);
        assert!(!revisions.is_empty());
        for (at, hour) in revisions {
            assert_ne!(hour.status, Status::ConfirmedZero, "as of {at}");
        }
        // A minute after the anchor, when a zero would be proven.
        let hour = reader.hour(NINE, Knowledge::AsOf((NINE + 66) * NS));
        assert_eq!(hour.status, Status::Unknown(UnknownReason::InsideGap));
    }
}

/// The early minute's edge: a recorder back with its first frame at exactly
/// 08:59:00 may have folded a payment 09:00 names into that frame, so 09:00
/// is unknown; back a millisecond earlier, every payment 09:00 can name was
/// seen by joined rows, and 09:00 is a zero. A step received at those two
/// times on a running socket is 09:00's, and not (08:00's, unnamed), the
/// same edge.
#[test]
fn a_gap_ending_at_the_early_edge_counts_and_one_just_before_does_not() {
    let edge = NINE_MS - NAMING_LEAD_NS / 1_000_000;
    let rows = outage_before_nine(edge - 20_000, edge, FLAT);
    let read = read_hours(&hour_rows(&rows));
    assert_eq!(read.intervals[&NINE], Interval::Unknown);
    assert_eq!(read.gaps, [gap(FLAT, FLAT, &[NINE])]);

    let rows = outage_before_nine(edge - 20_000, edge - 1, FLAT);
    let read = read_hours(&hour_rows(&rows));
    assert_eq!(read.intervals[&NINE], Interval::ConfirmedZero);
    assert_eq!(read.gaps, [gap(FLAT, FLAT, &[])]);

    for (step_ms, named) in [(edge, true), (edge - 1, false)] {
        // Frames every second through `step_ms`, the counter moving there.
        let counter = move |ms: i64| if ms < step_ms { FLAT } else { FLAT + 7 };
        let mut seen = frames(step_ms - 900_000, step_ms + 1_500_000, counter);
        seen.push((NINE_MS + 5_000, Seen::Anchor(NINE, FLAT + 7)));
        let read = read_hours(&hour_rows(&record_scenario(EIGHT, seen)));
        if named {
            assert_eq!(read.intervals[&NINE], Interval::Observed(vec![7]));
            assert!(read.unnamed.is_empty());
        } else {
            // 08:00's, which no anchor named; 09:00 took none.
            assert_eq!(read.unnamed, [7]);
            assert_eq!(read.unnamed_hours.iter().collect::<Vec<_>>(), [&EIGHT]);
            assert_eq!(read.intervals[&NINE], Interval::ConfirmedZero);
        }
    }
}

/// A payment received early (08:59:40) on a running socket is 09:00's, and
/// stays observed when the recorder restarts just after it (08:59:50 to
/// 09:00:20) with the counter unchanged; with no restart it is observed
/// too.
#[test]
fn an_early_payment_seen_before_a_gap_stays_observed() {
    let step_ms = NINE_MS - 20_000;
    let counter = move |ms: i64| if ms < step_ms { FLAT } else { FLAT + 7 };
    for restart in [true, false] {
        let mut seen = frames(2_640_000, NINE_MS - 10_000, counter);
        let back_ms = if restart {
            seen.push((NINE_MS - 9_000, Seen::Restart));
            NINE_MS + 20_000
        } else {
            NINE_MS - 10_000
        };
        seen.extend(frames(back_ms, NINE_MS + 1_200_000, counter));
        seen.push((3_000_000, Seen::Anchor(EIGHT, FLAT)));
        seen.push((NINE_MS + 25_000, Seen::Anchor(NINE, FLAT + 7)));
        let read = read_hours(&hour_rows(&record_scenario(EIGHT, seen)));
        assert_eq!(read.intervals[&NINE], Interval::Observed(vec![7]));
        let expected: Vec<Gap> = if restart {
            vec![gap(FLAT + 7, FLAT + 7, &[])]
        } else {
            Vec::new()
        };
        assert_eq!(read.gaps, expected, "restart {restart}");
    }
}

/// Uninterrupted frames from 08:44 to 10:20: 09:00, with no step, is a
/// genuine zero, and a step at 10:00 is observed.
#[test]
fn uninterrupted_coverage_proves_a_zero() {
    let counter = |ms: i64| {
        if ms < 2 * NINE_MS + 2_000 {
            FLAT
        } else {
            FLAT + 3
        }
    };
    let mut seen = frames(2_640_500, 8_400_000, counter);
    seen.extend([
        (3_000_000, Seen::Anchor(EIGHT, FLAT)),
        (NINE_MS + 5_000, Seen::Anchor(NINE, FLAT)),
        (2 * NINE_MS + 5_000, Seen::Anchor(TEN, FLAT + 3)),
    ]);
    let rows = record_scenario(EIGHT, seen);
    let read = read_hours(&hour_rows(&rows));
    assert_eq!(read.intervals[&NINE], Interval::ConfirmedZero);
    assert_eq!(read.intervals[&TEN], Interval::Observed(vec![3]));
    assert!(read.gaps.is_empty());
    assert_eq!(checked(&rows, NINE), Reading::ConfirmedZero);
}
