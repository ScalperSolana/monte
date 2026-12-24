//! The funding check over a window wider than the recording: the hours
//! no row covers are listed as not recorded and count as unknown.

use super::funding::{Options, Reading, UnknownReason, check};
use super::funding_report::render;
use super::funding_tests::{EIGHT, SEVEN, SIX, overview, sol, two_hours};
use std::collections::BTreeMap;

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// SOL's rows run from 05:50 to 07:15. Asked for 04:00 to 09:00, the check
/// lists 04:00 (before the first row) and 08:00 (after the last) as not
/// recorded, counts them as unknown, and fails them (with the
/// recording's first hour, unknown anyway) under `--max-unknown 0`; the hours the rows cover read as without a window. The report gives
/// the span the rows were received in.
#[test]
fn hours_of_the_window_outside_the_recording_are_not_recorded() {
    let report = |max_unknown| {
        check(
            &sol(two_hours()),
            &overview("0.000700000000", "0"),
            &BTreeMap::new(),
            &Options {
                from: Some(SIX - 2 * HOUR),
                to: Some(EIGHT + HOUR),
                max_unknown,
            },
        )
    };
    let wide = report(None);
    let market = &wide.markets[0];
    let hours: Vec<(i64, bool)> = market
        .hours
        .iter()
        .map(|line| {
            (
                line.hour,
                line.reading
                    == Reading::Unknown {
                        reason: UnknownReason::NotRecorded,
                    },
            )
        })
        .collect();
    assert_eq!(
        hours,
        [
            (SIX - 2 * HOUR, true),
            (SIX - HOUR, false),
            (SIX, false),
            (SEVEN, false),
            (EIGHT, true),
        ]
    );
    assert_eq!(market.counts.hours, 5);
    assert_eq!(market.counts.unknown_not_recorded, 2);
    // With the recording's first hour, 05:00, which no joined rows prove.
    assert_eq!(market.counts.unknown(), 3);
    assert_eq!(market.hours[4].overview.as_deref(), Some("0.000700000000"));
    assert_eq!(
        market.recorded,
        Some(((SIX - 600) * NS, (SEVEN + 900) * NS))
    );
    assert!(wide.passed(), "{:?}", wide.all_problems());
    let text = render(&wide);
    assert!(
        text.contains(
            "== SOL (7 rows, received 2026-12-22T05:50:00.000Z to 2026-12-22T07:15:00.000Z)"
        ),
        "{text}"
    );
    assert!(
        text.contains("2026-12-22T08:00Z") && text.contains("not recorded"),
        "{text}"
    );
    let strict = report(Some(0.0));
    assert_eq!(
        strict.all_problems(),
        ["SOL: 3 of 5 hours unknown, above the limit of 0"]
    );
}

/// A window that is only bounded on one side lists only the hours on that
/// side: hours after the last row are not recorded only up to a `--to`.
#[test]
fn a_window_bounded_on_one_side_extends_the_hours_on_that_side_only() {
    let hours = |from, to| {
        check(
            &sol(two_hours()),
            &overview("0.000700000000", "0"),
            &BTreeMap::new(),
            &Options {
                from,
                to,
                max_unknown: None,
            },
        )
        .markets[0]
            .hours
            .iter()
            .map(|line| line.hour)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        hours(Some(SIX - 3 * HOUR), None),
        [SIX - 3 * HOUR, SIX - 2 * HOUR, SIX - HOUR, SIX, SEVEN]
    );
    assert_eq!(
        hours(None, Some(EIGHT + 2 * HOUR)),
        [SIX - HOUR, SIX, SEVEN, EIGHT, EIGHT + HOUR]
    );
    // A bound inside an hour takes the whole hours after it.
    assert_eq!(
        hours(Some(SIX - 2 * HOUR + 1), Some(SEVEN)),
        [SIX - HOUR, SIX]
    );
}
