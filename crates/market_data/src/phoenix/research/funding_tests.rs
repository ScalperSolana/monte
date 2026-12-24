//! The research reader's answers over time on the recorder's own rows: a
//! counter that comes back, a late anchor, a restart, a zero waiting for
//! its proof, a later unnamed step and an hour that is not hourly.

use super::funding::{FundingReader, Knowledge, Status, UnknownReason, Window};
use super::lookahead_tests::hour_rows;
use super::source::Source;
use crate::phoenix::funding::FundingRow;
use crate::phoenix::funding_test_support::{
    EIGHT, NINE, NS, Seen, every_second, non_hourly_nine, record_scenario, repeated_counter,
    restart_across_nine, revisited_counter, two_hour_outage, zero_hour,
};

pub(super) fn reader(rows: &[FundingRow]) -> FundingReader {
    FundingReader::from_rows("SOL", hour_rows(rows), Source::Synthetic).unwrap()
}

/// Unix ns of `ms` milliseconds past 08:00, the scenarios' clock.
fn at_ms(ms: i64) -> i64 {
    EIGHT * NS + ms * 1_000_000
}

fn status(reader: &FundingReader, hour: i64, t_ns: i64) -> Status {
    reader.hour(hour, Knowledge::AsOf(t_ns)).status
}

/// 100 → 107 at 09:00 → 100 at 10:00, REST down for the 09:00 hour: the
/// -7 is 10:00's only once 10:00's anchor names it, and before that its
/// hour is unknown for an unnamed step, never observed at -7. The 08:00
/// anchor showing 100 never names the return to 100, at any time.
#[test]
fn a_counter_100_107_100_pays_each_step_in_its_own_hour() {
    let rows = repeated_counter();
    let reader = reader(&rows);
    let ten = NINE + 3_600;
    let anchor_ns = at_ms(2 * 3_600_000 + 5_000);
    let final_view = reader.final_view();
    assert_eq!(
        final_view.hour(EIGHT).unwrap().status,
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    assert_eq!(
        final_view.hour(NINE).unwrap().status,
        Status::Unknown(UnknownReason::UnnamedStep)
    );
    let hour = final_view.hour(ten).unwrap();
    assert_eq!(
        (hour.status.clone(), hour.step_quote_lots_per_base_lot),
        (Status::Observed, Some(-7))
    );
    assert_eq!(hour.knowable_ns, Some(anchor_ns));
    let early = reader.hour(ten, Knowledge::AsOf(anchor_ns - NS));
    assert_eq!(early.status, Status::Unknown(UnknownReason::UnnamedStep));
    assert_eq!(early.step_quote_lots_per_base_lot, None);
    assert!(early.steps.is_empty());
    for row in hour_rows(&rows) {
        let eight = reader.hour(EIGHT, Knowledge::AsOf(row.received_ns));
        assert_ne!(
            eight.status,
            Status::Observed,
            "08:00 at {}",
            row.received_ns
        );
        let nine = reader.hour(NINE, Knowledge::AsOf(row.received_ns));
        assert_ne!(
            nine.status,
            Status::Observed,
            "09:00 at {}",
            row.received_ns
        );
    }

    // 100, 107, 100, 107: the 09:00 anchor showing 107 names only the
    // first +7; 11:00's own anchor names the second.
    let reader = super::funding_tests::reader(&revisited_counter());
    let eleven = NINE + 7_200;
    let anchor_ns = at_ms(3 * 3_600_000 + 5_000);
    assert_eq!(
        status(&reader, eleven, anchor_ns - NS),
        Status::Unknown(UnknownReason::UnnamedStep)
    );
    let hour = reader.hour(eleven, Knowledge::AsOf(anchor_ns));
    assert_eq!(
        (hour.status, hour.step_quote_lots_per_base_lot),
        (Status::Observed, Some(7))
    );
    assert_eq!(status(&reader, NINE, i64::MAX), Status::Observed);
}

/// A step at 09:00:01 with REST down until an anchor at 09:20 naming
/// 09:00: as of 09:10 the hour is unknown for an unnamed step and has no
/// amount; from the anchor's receive time it is observed, knowable from
/// that time and observed at the step's.
#[test]
fn a_late_anchor_leaves_the_step_unnamed_until_it_arrives() {
    let counter = |second: i64| if second < 3_601 { 100 } else { 107 };
    let mut seen = vec![
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        (4_800_000, Seen::Anchor(NINE, 107)),
        (7_205_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(2_640, 7_800, counter));
    let rows = record_scenario(EIGHT, seen);
    let reader = reader(&rows);
    let step_ns = at_ms(3_601_500);
    let anchor_ns = at_ms(4_800_000);
    let early = reader.hour(NINE, Knowledge::AsOf(NINE * NS + 600 * NS));
    assert_eq!(early.status, Status::Unknown(UnknownReason::UnnamedStep));
    assert_eq!(early.step_quote_lots_per_base_lot, None);
    assert_eq!(early.observed_ns, None);
    assert_eq!(
        status(&reader, NINE, anchor_ns - 1),
        Status::Unknown(UnknownReason::UnnamedStep)
    );
    let named = reader.hour(NINE, Knowledge::AsOf(anchor_ns));
    assert_eq!(named.status, Status::Observed);
    assert_eq!(named.step_quote_lots_per_base_lot, Some(7));
    assert_eq!(named.knowable_ns, Some(anchor_ns));
    assert_eq!(named.observed_ns, Some(step_ns));
    assert_eq!(named.steps[0].received_ns, step_ns);
    assert_eq!(
        named.revision,
        reader.hour(NINE, Knowledge::AsOf(anchor_ns - 1)).revision + 1
    );
    assert_eq!(reader.final_view().hour(NINE), Some(&named));
}

/// A restart across 09:00 leaves the hour unknown inside the gap at every
/// time after the restart, with or without a step across it; the gap's
/// total is the coverage's and no hour's. A two-hour outage keeps its total
/// and both hours unknown.
#[test]
fn a_restart_across_the_settlement_is_unknown_with_its_gap_total() {
    for (after, total) in [(54_021, 7), (54_014, 0)] {
        let rows = restart_across_nine(after);
        let reader = reader(&rows);
        let back_ns = at_ms(3_620_500);
        for row in hour_rows(&rows)
            .iter()
            .filter(|row| row.received_ns >= back_ns)
        {
            let hour = reader.hour(NINE, Knowledge::AsOf(row.received_ns));
            assert_eq!(
                hour.status,
                Status::Unknown(UnknownReason::InsideGap),
                "{after} at {}",
                row.received_ns
            );
            assert_eq!(hour.step_quote_lots_per_base_lot, None);
        }
        let coverage = reader.coverage();
        assert_eq!(coverage.gaps.len(), 1);
        assert_eq!(coverage.gaps[0].total, total);
        assert_eq!(coverage.gaps[0].intervals, [NINE]);
        assert_eq!(coverage.runs.len(), 2);
        // Before the recorder came back the gap was not yet seen: the
        // coverage and rows as of then hold nothing received later.
        let before = Knowledge::AsOf(back_ns - 1);
        let early = reader.coverage_at(before);
        assert!(early.gaps.is_empty(), "{after}: {early:?}");
        assert_eq!(early.runs.len(), 1);
        let known = reader.rows_at(before);
        assert!(known.iter().all(|row| row.received_ns < back_ns));
        assert_eq!(
            known.len(),
            hour_rows(&rows)
                .iter()
                .filter(|row| row.received_ns < back_ns)
                .count()
        );
        assert_eq!(reader.coverage_at(Knowledge::Final), coverage);
        assert_eq!(reader.coverage_at(Knowledge::AsOf(i64::MAX)), coverage);
        assert!(reader.rows_at(Knowledge::AsOf(EIGHT * NS)).is_empty());
    }
    let reader = reader(&two_hour_outage());
    let view = reader.final_view();
    for hour in [NINE, NINE + 3_600] {
        assert_eq!(
            view.hour(hour).unwrap().status,
            Status::Unknown(UnknownReason::InsideGap)
        );
    }
    assert_eq!(
        view.hour(NINE + 7_200)
            .unwrap()
            .step_quote_lots_per_base_lot,
        Some(2)
    );
    assert_eq!(reader.coverage().gaps[0].total, 16);
}

/// A zero is unknown until the joined row 60 s past both the hour and its
/// first anchor arrives: before the anchor nothing names the hour, then no
/// joined rows run across it, then it is a confirmed zero knowable and
/// observed at that row.
#[test]
fn a_zero_is_unknown_until_its_proof_arrives() {
    // REST ahead: the anchor at 09:00:00.2; the 09:15:00.5 seed proves it.
    let reader = reader(&zero_hour(3_600_200, 4_800));
    let proof_ns = NINE * NS + 900 * NS + 500_000_000;
    assert_eq!(
        status(&reader, NINE, NINE * NS + 300 * NS),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    assert_eq!(
        status(&reader, NINE, proof_ns - 1),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    let zero = reader.hour(NINE, Knowledge::AsOf(proof_ns));
    assert_eq!(zero.status, Status::ConfirmedZero);
    assert_eq!(zero.step_quote_lots_per_base_lot, Some(0));
    assert_eq!(
        (zero.knowable_ns, zero.observed_ns),
        (Some(proof_ns), Some(proof_ns))
    );

    // REST behind: the anchor at 09:14:30; the 09:15 seed is too soon, the
    // 09:30 seed proves it.
    let reader = super::funding_tests::reader(&zero_hour(4_470_000, 5_700));
    let anchor_ns = at_ms(4_470_000);
    let proof_ns = NINE * NS + 1_800 * NS + 500_000_000;
    assert_eq!(
        status(&reader, NINE, anchor_ns - 1),
        Status::Unknown(UnknownReason::NotNamed)
    );
    assert_eq!(
        status(&reader, NINE, anchor_ns),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    assert_eq!(
        status(&reader, NINE, proof_ns - 1),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    let zero = reader.hour(NINE, Knowledge::AsOf(proof_ns));
    assert_eq!(zero.status, Status::ConfirmedZero);
    assert_eq!(
        (zero.knowable_ns, zero.observed_ns),
        (Some(proof_ns), Some(proof_ns))
    );
    // Before 09:00 the hour lies past the rows: not recorded yet.
    assert_eq!(
        status(&reader, NINE, NINE * NS - 1),
        Status::Unknown(UnknownReason::NotRecorded)
    );
}

/// REST behind, the anchor naming 09:00 at 09:14:00.5: the zero is known at
/// the first joined row a minute after it, the 09:15 seed received at
/// exactly 09:15:00.5, and not before.
#[test]
fn a_zero_is_known_at_the_row_a_minute_after_its_naming() {
    let reader = reader(&zero_hour(4_440_500, 5_700));
    let proof_ns = at_ms(4_500_500);
    assert_eq!(proof_ns, NINE * NS + 900 * NS + 500_000_000);
    assert_eq!(
        status(&reader, NINE, proof_ns - 1),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
    let zero = reader.hour(NINE, Knowledge::AsOf(proof_ns));
    assert_eq!(zero.status, Status::ConfirmedZero);
    assert_eq!(
        (zero.knowable_ns, zero.observed_ns),
        (Some(proof_ns), Some(proof_ns))
    );
    assert_eq!(
        reader.final_view().hour(NINE).unwrap().knowable_ns,
        Some(proof_ns)
    );
}

/// 09:00 a confirmed zero, until a step at 09:40 that no anchor names makes
/// it unknown: each answer is listed with the time it first held, and as
/// of any time before the step the earlier answer is given.
#[test]
fn a_later_unnamed_step_revises_the_hour() {
    let counter = |second: i64| if second < 6_000 { 100 } else { 104 };
    let mut seen = vec![
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        (3_605_000, Seen::Anchor(NINE, 100)),
        (7_205_000, Seen::Anchor(NINE + 3_600, 104)),
    ];
    seen.extend(every_second(2_640, 9_000, counter));
    let reader = reader(&record_scenario(EIGHT, seen));
    let seed_nine = NINE * NS + 500_000_000;
    let anchor_ns = at_ms(3_605_000);
    let proof_ns = NINE * NS + 900 * NS + 500_000_000;
    let step_ns = at_ms(6_000_500);
    let revisions: Vec<(i64, Status, u32)> = reader
        .revisions(NINE)
        .into_iter()
        .map(|(at, hour)| (at, hour.status, hour.revision))
        .collect();
    let first_ns = reader.span().unwrap().0;
    assert_eq!(
        revisions,
        [
            (first_ns, Status::Unknown(UnknownReason::NotRecorded), 0),
            (seed_nine, Status::Unknown(UnknownReason::NotNamed), 1),
            (
                anchor_ns,
                Status::Unknown(UnknownReason::NoJoinedRowsAcross),
                2
            ),
            (proof_ns, Status::ConfirmedZero, 3),
            (step_ns, Status::Unknown(UnknownReason::UnnamedStep), 4),
        ]
    );
    assert_eq!(status(&reader, NINE, step_ns - 1), Status::ConfirmedZero);
    let last = reader.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(last.status, Status::Unknown(UnknownReason::UnnamedStep));
    assert_eq!((last.knowable_ns, last.revision), (Some(step_ns), 4));
}

/// An anchor giving 09:00 an interval of 28,800 s makes it unsupported,
/// with that interval, at every time from the anchor on.
#[test]
fn an_unsupported_interval_is_reported() {
    let rows = non_hourly_nine();
    let reader = reader(&rows);
    let anchor_ns = at_ms(3_605_000);
    let hour = reader.hour(NINE, Knowledge::AsOf(anchor_ns));
    assert_eq!(
        hour.status,
        Status::Unsupported {
            interval_seconds: Some(28_800)
        }
    );
    assert_eq!(hour.interval_seconds, Some(28_800));
    assert_eq!(reader.final_view().hour(NINE), Some(&hour));
    assert_eq!(
        status(&reader, EIGHT, i64::MAX),
        Status::Unknown(UnknownReason::NoJoinedRowsAcross)
    );
}

/// A bounded window lists every hour in it, those before the rows and
/// after them unknown as not recorded, and nothing outside it.
#[test]
fn a_window_lists_every_hour_unknown_ones_too() {
    let reader = reader(&zero_hour(3_600_200, 4_800));
    let window = Window {
        from_s: Some(EIGHT - 7_200),
        to_s: Some(NINE + 7_200),
    };
    let view = reader.view(Knowledge::Final, window);
    let listed: Vec<(i64, Status)> = view
        .hours
        .iter()
        .map(|hour| (hour.hour_s, hour.status.clone()))
        .collect();
    assert_eq!(
        listed,
        [
            (EIGHT - 7_200, Status::Unknown(UnknownReason::NotRecorded)),
            (EIGHT - 3_600, Status::Unknown(UnknownReason::NotRecorded)),
            (EIGHT, Status::Unknown(UnknownReason::NoJoinedRowsAcross)),
            (NINE, Status::ConfirmedZero),
            (NINE + 3_600, Status::Unknown(UnknownReason::NotRecorded)),
        ]
    );
}
