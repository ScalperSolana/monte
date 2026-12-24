//! Funding cash flows: each payment once, `−position × step` in exact quote
//! lots and USDC text, and every hour whose settlement or eligible position
//! is unknown listed as incomplete, never counted as a zero.

use super::funding::{
    FundingHour, FundingReader, Knowledge, SettlementMark, Status, StepRef, UnknownReason, Window,
};
use super::funding_tests::reader;
use super::lookahead_tests::hour_rows;
use super::pnl::{
    EligibleRule, Incomplete, Payment, PositionTimeline, charged_window, funding_pnl,
    funding_pnl_each_hour, hour_payments, usdc_text,
};
use super::source::Source;
use crate::phoenix::funding::FundingRow;
use crate::phoenix::funding_test_support::{
    EIGHT, NINE, NS, Seen, every_second, four_hours, non_hourly_nine, record_market,
    record_scenario, recorder_outage, rest_missed_hour, zero_hour,
};

/// An observed hour starting at 09:00 with these steps, each received at
/// its time (ns).
fn observed(steps: &[(i64, i64)]) -> FundingHour {
    FundingHour {
        instrument: "PHOENIX.SOLUSDCP".to_owned(),
        hour_s: NINE,
        interval_start_s: NINE,
        interval_starts: vec![NINE],
        interval_seconds: Some(3_600),
        status: Status::Observed,
        step_quote_lots_per_base_lot: Some(steps.iter().map(|(step, _)| step).sum()),
        steps: steps
            .iter()
            .enumerate()
            .map(|(at, (step, received_ns))| StepRef {
                step: *step,
                previous: 100,
                counter: 100_i64.saturating_add(*step),
                received_ns: *received_ns,
                interval_start_s: NINE,
                slot: Some(1),
                row_index: at,
                settlement_mark: Some(SettlementMark {
                    text: "55.39".to_owned(),
                    ticks: Some(5_539),
                }),
            })
            .collect(),
        settlement_mark: None,
        rate: None,
        observed_ns: steps.last().map(|(_, at)| *at),
        knowable_ns: steps.last().map(|(_, at)| *at),
        revision: 0,
        source: Source::Synthetic,
    }
}

/// `lots` held from 08:00 to 11:00.
fn holding(lots: i64) -> PositionTimeline {
    PositionTimeline {
        changes: vec![(EIGHT * NS, lots)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (EIGHT + 3 * 3_600) * NS,
    }
}

const RULE: EligibleRule = EligibleRule::ConstantOverSettlementWindow;

#[test]
fn cash_flow_is_minus_position_times_step() {
    let step_ns = NINE * NS + 1_200_000_000;
    let hour = observed(&[(7, step_ns)]);
    let long = &hour_payments(&hour, &holding(10), RULE)[0];
    assert_eq!(long.eligible_base_lots, Some(10));
    assert_eq!(long.cash_quote_lots, Some(-70));
    assert_eq!(long.cash_usdc.as_deref(), Some("-0.000070"));
    assert_eq!(
        (long.incomplete.clone(), long.at_observation),
        (None, false)
    );
    let short = &hour_payments(&hour, &holding(-10), RULE)[0];
    assert_eq!(short.cash_quote_lots, Some(70));
    assert_eq!(short.cash_usdc.as_deref(), Some("0.000070"));
    let flat = &hour_payments(&hour, &holding(0), RULE)[0];
    assert_eq!(
        (flat.cash_quote_lots, flat.incomplete.clone()),
        (Some(0), None)
    );
    assert_eq!(flat.cash_usdc.as_deref(), Some("0.000000"));
    // No overflow: i64::MAX lots at a step of i64::MAX.
    let hour = observed(&[(i64::MAX, step_ns)]);
    let huge = &hour_payments(&hour, &holding(i64::MAX), RULE)[0];
    let expected = -i128::from(i64::MAX) * i128::from(i64::MAX);
    assert_eq!(huge.cash_quote_lots, Some(expected));
    assert_eq!(usdc_text(1_234_567), "1.234567");
    assert_eq!(usdc_text(-1), "-0.000001");
    assert_eq!(usdc_text(-1_000_000), "-1.000000");
    // Two steps in one hour are two payments, each with its own key.
    let hour = observed(&[(7, step_ns), (-3, step_ns + 600 * NS)]);
    let payments = hour_payments(&hour, &holding(10), RULE);
    let cash: Vec<_> = payments
        .iter()
        .map(|payment| (payment.step_index, payment.cash_quote_lots))
        .collect();
    assert_eq!(cash, [(0, Some(-70)), (1, Some(30))]);
}

/// A step of −7 named by its own anchor pays a long +70 quote lots and
/// charges a short 70.
#[test]
fn negative_funding_pays_a_long() {
    let counter = |second: i64| if second < 3_602 { 100 } else { 93 };
    let mut seen = vec![
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        (3_605_000, Seen::Anchor(NINE, 93)),
    ];
    seen.extend(every_second(2_640, 5_000, counter));
    let reader = reader(&record_scenario(EIGHT, seen));
    let hour = reader.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.step_quote_lots_per_base_lot, Some(-7));
    let positions = PositionTimeline {
        changes: vec![(NINE * NS - 600 * NS, 10)],
        known_from_ns: NINE * NS - 600 * NS,
        known_to_ns: NINE * NS + 1_800 * NS,
    };
    let report = funding_pnl(&reader, Knowledge::Final, &positions, RULE);
    assert_eq!(report.payments.len(), 1, "{report:#?}");
    assert_eq!(report.payments[0].cash_usdc.as_deref(), Some("0.000070"));
    assert_eq!((report.known_quote_lots, report.complete), (70, true));
    let short = PositionTimeline {
        changes: vec![(positions.known_from_ns, -10)],
        ..positions
    };
    let report = funding_pnl(&reader, Knowledge::Final, &short, RULE);
    assert_eq!(report.payments[0].cash_usdc.as_deref(), Some("-0.000070"));
    assert_eq!(report.known_quote_lots, -70);
}

/// A position change between the hour and the step's receive time leaves
/// the payment incomplete under the default rule; the position at the
/// step's receive time gives a number, marked as such.
#[test]
fn a_position_change_inside_the_settlement_window_is_incomplete() {
    let hour = observed(&[(7, NINE * NS + 1_200_000_000)]);
    let positions = PositionTimeline {
        changes: vec![(EIGHT * NS, 10), (NINE * NS + 600_000_000, 4)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (EIGHT + 3 * 3_600) * NS,
    };
    let payment = &hour_payments(&hour, &positions, RULE)[0];
    assert_eq!(
        payment.incomplete,
        Some(Incomplete::PositionChangedInWindow)
    );
    assert_eq!(payment.cash_quote_lots, None);
    let payment = &hour_payments(&hour, &positions, EligibleRule::AtObservation)[0];
    assert_eq!(
        (payment.cash_quote_lots, payment.at_observation),
        (Some(-28), true)
    );
    assert_eq!(payment.incomplete, None);
    // A step received before the hour opens its window at its receive time.
    let early = observed(&[(7, NINE * NS - 30 * NS)]);
    let payment = &hour_payments(&early, &positions, RULE)[0];
    assert_eq!(payment.cash_quote_lots, Some(-70));
    // A window outside the vouched span is a position not known.
    let late = PositionTimeline {
        known_from_ns: NINE * NS + 1_000_000_000,
        ..positions.clone()
    };
    let payment = &hour_payments(&hour, &late, RULE)[0];
    assert_eq!(payment.incomplete, Some(Incomplete::PositionUnknown));
}

/// A confirmed zero pays nothing whatever the position, known or not; an
/// unknown hour with a position known flat all through it is complete at
/// zero.
#[test]
fn a_confirmed_zero_needs_no_position() {
    let reader = reader(&zero_hour(3_600_200, 4_800));
    let unknown = PositionTimeline {
        changes: vec![],
        known_from_ns: NINE * NS + 60 * NS,
        known_to_ns: NINE * NS + 120 * NS,
    };
    let hour = reader.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.status, Status::ConfirmedZero);
    let payment = &hour_payments(&hour, &unknown, RULE)[0];
    assert_eq!(
        (payment.cash_quote_lots, payment.incomplete.clone()),
        (Some(0), None)
    );
    assert_eq!(payment.eligible_base_lots, None);
    let report = funding_pnl(&reader, Knowledge::Final, &holding(10), RULE);
    let nine = report
        .payments
        .iter()
        .find(|payment| payment.hour_s == NINE)
        .unwrap();
    assert_eq!(
        (nine.cash_quote_lots, nine.incomplete.clone()),
        (Some(0), None)
    );
}

#[test]
fn an_unknown_hour_with_a_known_flat_position_is_complete() {
    let reader = reader(&rest_missed_hour());
    let hour = reader.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.status, Status::Unknown(UnknownReason::UnnamedStep));
    let flat = &hour_payments(&hour, &holding(0), RULE)[0];
    assert_eq!(
        (flat.cash_quote_lots, flat.incomplete.clone()),
        (Some(0), None)
    );
    // Flat but only until 09:30: not known.
    let partly = PositionTimeline {
        changes: vec![(EIGHT * NS, 0), (NINE * NS + 1_800 * NS, 5)],
        ..holding(0)
    };
    let payment = &hour_payments(&hour, &partly, RULE)[0];
    assert_eq!(
        payment.incomplete,
        Some(Incomplete::Settlement(UnknownReason::UnnamedStep))
    );
    // Flat only from 08:59:30: a step may be received up to a minute before
    // the hour it names, so not known either.
    let late = PositionTimeline {
        changes: vec![(EIGHT * NS, 5), (NINE * NS - 30 * NS, 0)],
        ..holding(0)
    };
    let payment = &hour_payments(&hour, &late, RULE)[0];
    assert_eq!(
        payment.incomplete,
        Some(Incomplete::Settlement(UnknownReason::UnnamedStep))
    );
}

/// A long of 10 across an hour REST missed, and across a recorder outage:
/// each unknown hour is listed and incomplete with its reason, its cash
/// is not counted, and the report is not complete.
#[test]
fn a_missing_hour_is_unknown_and_its_pnl_incomplete() {
    for (rows, reason) in [
        (rest_missed_hour(), UnknownReason::UnnamedStep),
        (recorder_outage(), UnknownReason::InsideGap),
    ] {
        let reader = reader(&rows);
        let report = funding_pnl(&reader, Knowledge::Final, &holding(10), RULE);
        let nine = report
            .payments
            .iter()
            .find(|payment| payment.hour_s == NINE)
            .unwrap();
        assert_eq!(nine.status, Status::Unknown(reason));
        assert_eq!(nine.incomplete, Some(Incomplete::Settlement(reason)));
        assert_eq!(nine.cash_quote_lots, None);
        assert!(!report.complete);
        assert!(report.incomplete_hours.contains(&NINE));
        let known: i128 = report
            .payments
            .iter()
            .filter(|payment| payment.incomplete.is_none())
            .filter_map(|payment| payment.cash_quote_lots)
            .sum();
        assert_eq!(report.known_quote_lots, known);
    }
}

/// Hours with no row at all while a position is held are listed and
/// incomplete, as not recorded: a position held past the recording is
/// never charged nothing.
#[test]
fn an_hour_with_no_rows_is_listed_incomplete() {
    let reader = reader(&zero_hour(3_600_200, 4_800));
    let positions = PositionTimeline {
        changes: vec![(EIGHT * NS, 10)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (NINE + 3 * 3_600) * NS,
    };
    let window = charged_window(&positions);
    assert_eq!(
        (window.from_s, window.to_s),
        (Some(EIGHT), Some(NINE + 4 * 3_600))
    );
    let report = funding_pnl(&reader, Knowledge::Final, &positions, RULE);
    let hours: Vec<i64> = report
        .payments
        .iter()
        .map(|payment| payment.hour_s)
        .collect();
    assert_eq!(hours, (0..5).map(|n| EIGHT + n * 3_600).collect::<Vec<_>>());
    for hour in [NINE + 3_600, NINE + 7_200, NINE + 10_800] {
        let payment = report
            .payments
            .iter()
            .find(|payment| payment.hour_s == hour)
            .unwrap();
        assert_eq!(
            payment.incomplete,
            Some(Incomplete::Settlement(UnknownReason::NotRecorded))
        );
    }
    assert!(!report.complete);
}

/// An hour whose interval is not hourly is reported unsupported and its
/// payment incomplete.
#[test]
fn an_unsupported_interval_leaves_its_pnl_incomplete() {
    let reader = reader(&non_hourly_nine());
    let report = funding_pnl(&reader, Knowledge::Final, &holding(10), RULE);
    let nine = report
        .payments
        .iter()
        .find(|payment| payment.hour_s == NINE)
        .unwrap();
    assert_eq!(
        nine.status,
        Status::Unsupported {
            interval_seconds: Some(28_800)
        }
    );
    assert_eq!(nine.incomplete, Some(Incomplete::Unsupported));
    assert!(!report.complete);
}

/// The payments of `hour` in `report`.
fn of_hour(report: &super::pnl::PnlReport, hour: i64) -> Vec<&Payment> {
    report
        .payments
        .iter()
        .filter(|payment| payment.hour_s == hour)
        .collect()
}

/// +7 at 09:00:01.5 with REST down until an anchor at 09:20 naming 09:00:
/// read an hour at a time as known 90 s after it, a long of 10 owes
/// nothing known for 09:00 (its step is unnamed then), and the -70 counts
/// only once the anchor has arrived. Each hour's payments are exactly
/// those of a reader holding only the rows received by then.
#[test]
fn each_hour_pnl_uses_only_rows_received_by_then() {
    let counter = |second: i64| if second < 3_601 { 100 } else { 107 };
    let mut seen = vec![
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        (4_800_000, Seen::Anchor(NINE, 107)),
        (7_205_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(2_640, 7_800, counter));
    let rows = record_scenario(EIGHT, seen);
    let reader = reader(&rows);
    let positions = holding(10);
    let hindsight = funding_pnl(&reader, Knowledge::Final, &positions, RULE);
    let nine = of_hour(&hindsight, NINE);
    assert_eq!(nine.len(), 1);
    assert_eq!(
        (nine[0].cash_quote_lots, nine[0].incomplete.clone()),
        (Some(-70), None)
    );

    let early = funding_pnl_each_hour(&reader, 90 * NS, &positions, RULE);
    let nine = of_hour(&early, NINE);
    assert_eq!(nine.len(), 1, "{early:#?}");
    assert_eq!(
        nine[0].incomplete,
        Some(Incomplete::Settlement(UnknownReason::UnnamedStep))
    );
    assert_eq!(nine[0].cash_quote_lots, None);
    assert!(!early.complete);
    assert!(early.incomplete_hours.contains(&NINE));

    let late = funding_pnl_each_hour(&reader, 1_800 * NS, &positions, RULE);
    let nine = of_hour(&late, NINE);
    assert_eq!(
        (nine[0].cash_quote_lots, nine[0].incomplete.clone()),
        (Some(-70), None)
    );

    for lag in [90 * NS, 1_199 * NS, 1_200 * NS, 1_800 * NS] {
        let report = funding_pnl_each_hour(&reader, lag, &positions, RULE);
        let hours: Vec<i64> = report
            .payments
            .iter()
            .map(|payment| payment.hour_s)
            .collect();
        for hour in hours {
            let cut = hour * NS + lag;
            let known: Vec<_> = hour_rows(&rows)
                .into_iter()
                .filter(|row| row.received_ns <= cut)
                .collect();
            let alone = FundingReader::from_rows("SOL", known, Source::Synthetic).unwrap();
            let expected = funding_pnl(&alone, Knowledge::Final, &positions, RULE);
            let strip = |payments: Vec<&Payment>| -> Vec<_> {
                payments
                    .into_iter()
                    .map(|payment| {
                        (
                            payment.step,
                            payment.cash_quote_lots,
                            payment.incomplete.clone(),
                            payment.status.clone(),
                        )
                    })
                    .collect()
            };
            assert_eq!(
                strip(of_hour(&report, hour)),
                strip(of_hour(&expected, hour)),
                "hour {hour} at lag {lag}"
            );
        }
    }
}

/// GOLD's hour with two interval starts, 09:00:00 naming the +7 received
/// at 09:00:02.5 and 09:00:07 with none: the step's settlement window opens
/// at its own start, so a long of 10 closed at 09:00:01 is a change inside
/// it, never a flat position paying nothing.
fn two_starts() -> Vec<FundingRow> {
    let counter = |second: i64| if second < 3_602 { 100 } else { 107 };
    let mut seen = every_second(2_640, 5_000, counter);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 100)));
    seen.push((3_605_000, Seen::Anchor(NINE, 107)));
    seen.push((3_612_000, Seen::Anchor(NINE + 7, 107)));
    record_market(EIGHT, "GOLD", seen)
}

#[test]
fn a_step_settles_from_its_own_interval_start() {
    let rows = two_starts();
    let reader = FundingReader::from_rows("GOLD", hour_rows(&rows), Source::Synthetic).unwrap();
    let hour = reader.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.status, Status::Observed);
    assert_eq!(hour.interval_starts, [NINE, NINE + 7]);
    assert_eq!(hour.interval_start_s, NINE + 7);
    assert_eq!(hour.steps.len(), 1);
    assert_eq!(hour.steps[0].interval_start_s, NINE);
    let step_ns = hour.steps[0].received_ns;
    assert!(step_ns > NINE * NS + NS && step_ns < (NINE + 7) * NS);
    let closed = PositionTimeline {
        changes: vec![(EIGHT * NS, 10), (NINE * NS + NS, 0)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (EIGHT + 3 * 3_600) * NS,
    };
    let payment = &hour_payments(&hour, &closed, RULE)[0];
    assert_eq!(payment.interval_start_s, NINE);
    assert_eq!(
        payment.incomplete,
        Some(Incomplete::PositionChangedInWindow)
    );
    assert_eq!(payment.cash_quote_lots, None);
    // Held through the step, the long pays its -70.
    let payment = &hour_payments(&hour, &holding(10), RULE)[0];
    assert_eq!(
        (payment.cash_quote_lots, payment.incomplete.clone()),
        (Some(-70), None)
    );

    // An unknown hour whose only start is 09:00:07 may still hold a step
    // received from 08:59:00 (an unnamed step is the grid hour's): a long
    // closed at 08:59:05 is not known flat over it.
    let unknown = FundingHour {
        interval_start_s: NINE + 7,
        interval_starts: vec![NINE + 7],
        status: Status::Unknown(UnknownReason::UnnamedStep),
        step_quote_lots_per_base_lot: None,
        steps: Vec::new(),
        ..observed(&[])
    };
    let closed = PositionTimeline {
        changes: vec![(EIGHT * NS, 10), (NINE * NS - 55 * NS, 0)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (EIGHT + 3 * 3_600) * NS,
    };
    let payment = &hour_payments(&unknown, &closed, RULE)[0];
    assert_eq!(
        payment.incomplete,
        Some(Incomplete::Settlement(UnknownReason::UnnamedStep))
    );
    let flat = PositionTimeline {
        changes: vec![(EIGHT * NS, 10), (NINE * NS - 61 * NS, 0)],
        ..closed
    };
    let payment = &hour_payments(&unknown, &flat, RULE)[0];
    assert_eq!(
        (payment.cash_quote_lots, payment.incomplete.clone()),
        (Some(0), None)
    );
}

/// +7 received at `step_s` seconds past 08:00, named 09:00 by an anchor at
/// 09:00:05, the socket running from 08:44 to 10:20.
fn step_at(step_s: i64) -> FundingReader {
    let counter = move |second: i64| if second < step_s { 100 } else { 107 };
    let mut seen = every_second(2_640, 4_800, counter);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 100)));
    seen.push((3_605_000, Seen::Anchor(NINE, 107)));
    reader(&record_scenario(EIGHT, seen))
}

/// An hour starting outside the vouched span whose step may be received
/// inside it is charged: a step received after a span opening a second
/// past the hour, with its window starting before the span, is listed as a
/// position not known; a step received a few seconds before an hour, when
/// the span ends just after it, is paid; a step of such an hour settled
/// wholly outside the span is not the span's.
#[test]
fn an_hour_straddling_the_vouched_span_is_charged() {
    let stepped = step_at(3_602);
    let step_ns = stepped.final_view().hour(NINE).unwrap().steps[0].received_ns;
    assert_eq!(step_ns, NINE * NS + 2_500_000_000);
    let opened = PositionTimeline {
        changes: vec![(NINE * NS + NS, 10)],
        known_from_ns: NINE * NS + NS,
        known_to_ns: NINE * NS + 1_800 * NS,
    };
    let report = funding_pnl(&stepped, Knowledge::Final, &opened, RULE);
    let nine = of_hour(&report, NINE);
    assert_eq!(nine.len(), 1, "{report:#?}");
    assert_eq!(nine[0].incomplete, Some(Incomplete::PositionUnknown));
    assert!(!report.complete);
    assert!(report.incomplete_hours.contains(&NINE));
    // Opened after the step was received: not the span's.
    let after = PositionTimeline {
        changes: vec![(NINE * NS + 3 * NS, 10)],
        known_from_ns: NINE * NS + 3 * NS,
        known_to_ns: NINE * NS + 1_800 * NS,
    };
    let report = funding_pnl(&stepped, Knowledge::Final, &after, RULE);
    assert!(of_hour(&report, NINE).is_empty(), "{report:#?}");
    assert!(report.complete, "{report:#?}");

    // Received at 08:59:50.5, a span ending at 08:59:55 pays it.
    let early = step_at(3_590);
    let hour = early.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.steps[0].received_ns, NINE * NS - 9_500_000_000);
    let ended = PositionTimeline {
        changes: vec![(EIGHT * NS, 10)],
        known_from_ns: EIGHT * NS + 1_800 * NS,
        known_to_ns: NINE * NS - 5 * NS,
    };
    let report = funding_pnl(&early, Knowledge::Final, &ended, RULE);
    let nine = of_hour(&report, NINE);
    assert_eq!(nine.len(), 1, "{report:#?}");
    assert_eq!(
        (nine[0].cash_quote_lots, nine[0].incomplete.clone()),
        (Some(-70), None)
    );
    assert_eq!(report.known_quote_lots, -70);
    // 08:00 is unknown and the socket only ran from 08:44: its step may
    // have been received inside the span, so it is listed incomplete.
    let eight = of_hour(&report, EIGHT);
    assert_eq!(eight.len(), 1, "{report:#?}");
    assert_eq!(
        eight[0].incomplete,
        Some(Incomplete::Settlement(UnknownReason::NoJoinedRowsAcross))
    );
    assert!(!report.complete);
    // Ending before the step was received, the span does not pay it.
    let before = PositionTimeline {
        known_to_ns: NINE * NS - 20 * NS,
        ..ended
    };
    let report = funding_pnl(&early, Knowledge::Final, &before, RULE);
    assert!(of_hour(&report, NINE).is_empty(), "{report:#?}");

    // REST missed 09:00, so its +7 at 09:00:02.5 is unnamed and the hour
    // unknown. The socket ran all through, but the step row was received
    // inside a span opening at 09:00:01: listed incomplete, not dropped.
    let missed = reader(&rest_missed_hour());
    let hour = missed.final_view().hour(NINE).cloned().unwrap();
    assert_eq!(hour.status, Status::Unknown(UnknownReason::UnnamedStep));
    let report = funding_pnl(&missed, Knowledge::Final, &opened, RULE);
    let nine = of_hour(&report, NINE);
    assert_eq!(nine.len(), 1, "{report:#?}");
    assert_eq!(
        nine[0].incomplete,
        Some(Incomplete::Settlement(UnknownReason::UnnamedStep))
    );
    assert!(!report.complete);
}

/// Whether a straddling hour is charged is judged on what was known when
/// it is read. REST missed 09:00, so its +7 at 09:00:02 is unnamed, and a
/// span opening at 09:30 starts inside the hour's naming window. Read at
/// the end, the socket ran with no step from 09:30 to 10:00, so the hour
/// is not the span's. Read at 09:01:30, nothing after then is known, so
/// the hour is listed incomplete instead of dropped on later rows.
#[test]
fn a_straddling_hour_is_judged_on_the_rows_known_then() {
    let missed = reader(&rest_missed_hour());
    let span = PositionTimeline {
        changes: vec![(NINE * NS + 1_800 * NS, 10)],
        known_from_ns: NINE * NS + 1_800 * NS,
        known_to_ns: NINE * NS + 5_400 * NS,
    };
    let hindsight = funding_pnl(&missed, Knowledge::Final, &span, RULE);
    assert!(of_hour(&hindsight, NINE).is_empty(), "{hindsight:#?}");

    let early = funding_pnl_each_hour(&missed, 90 * NS, &span, RULE);
    let nine = of_hour(&early, NINE);
    assert_eq!(nine.len(), 1, "{early:#?}");
    assert!(nine[0].incomplete.is_some(), "{early:#?}");
    assert_eq!(nine[0].cash_quote_lots, None);
    assert!(early.incomplete_hours.contains(&NINE));
    assert!(!early.complete);
}

/// A report kept to a window holds only the payments of the hours the
/// window lists (its start included, its end excluded), with its sum,
/// completeness and incomplete hours from them alone; the long opened
/// before the window is still the one charged inside it. A window with no
/// hour keeps nothing and is complete at zero.
#[test]
fn a_report_kept_to_a_window_counts_only_its_hours() {
    // +7 at 09:00, +4 at 10:00, a zero at 11:00, 12:00 inside a restart.
    let rows = reader(&four_hours());
    let positions = PositionTimeline {
        changes: vec![(EIGHT * NS, 10)],
        known_from_ns: EIGHT * NS,
        known_to_ns: (EIGHT + 5 * 3_600) * NS - 1,
    };
    let whole = funding_pnl(&rows, Knowledge::Final, &positions, RULE);
    assert_eq!(whole.known_quote_lots, -110);
    let ten = NINE + 3_600;
    let kept = whole.clone().within(Window {
        from_s: Some(ten),
        to_s: Some(ten + 3_600),
    });
    assert_eq!(
        kept.payments
            .iter()
            .map(|payment| (
                payment.hour_s,
                payment.eligible_base_lots,
                payment.cash_quote_lots
            ))
            .collect::<Vec<_>>(),
        [(ten, Some(10), Some(-40))]
    );
    assert_eq!((kept.known_quote_lots, kept.complete), (-40, true));

    let late = whole.clone().within(Window {
        from_s: Some(ten + 3_600),
        to_s: Some(ten + 10_800),
    });
    assert_eq!(late.known_quote_lots, 0);
    assert!(!late.complete);
    assert_eq!(late.incomplete_hours, [ten + 7_200]);

    let none = whole.within(Window {
        from_s: Some(NINE + 600),
        to_s: Some(NINE + 1_200),
    });
    assert!(none.payments.is_empty());
    assert_eq!((none.known_quote_lots, none.complete), (0, true));
}
