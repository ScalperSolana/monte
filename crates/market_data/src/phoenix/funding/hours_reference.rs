//! The reading rule as first written, scanning every anchor for every step
//! and interval, kept for tests only: the indexed rule in
//! [`super::read_hours`] must read every scenario exactly as it does.

use super::super::FUNDING_INTERVAL_SECONDS;
use super::{
    Gap, HourRow, Interval, NAMING_LEAD_NS, NS, Read, RowKind, ZERO_MARGIN_NS, from_socket, joined,
    read_hours,
};
use crate::phoenix::funding_test_support::{EIGHT, Seen, record_scenario, scenarios};
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::collections::BTreeMap;

/// The documented rule, read the slow way.
pub(super) fn read_hours_reference(rows: &[HourRow]) -> Read {
    // Runs of joined socket rows, as (first, last) receive times.
    let mut runs: Vec<(i64, i64)> = Vec::new();
    // (row index, step, counter before, counter after, receive time) of
    // observed steps.
    let mut payments = Vec::new();
    // (counter before, counter after, receive time before, receive time after).
    let mut breaks = Vec::new();
    let mut previous: Option<&HourRow> = None;
    for (at, row) in rows.iter().enumerate() {
        if !from_socket(row) {
            continue;
        }
        match previous {
            Some(before) if joined(before, row) => {
                // A previous socket row always opened a run.
                if let Some(run) = runs.last_mut() {
                    run.1 = row.received_ns;
                }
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
        .filter_map(|(at, row)| {
            Some((
                at,
                row.funding_start_interval?,
                row.counter,
                row.received_ns,
            ))
        })
        .collect();
    let hour_ns = i64::from(FUNDING_INTERVAL_SECONDS) * NS;
    // Whether the hour starting at `start` (Unix seconds) can name a step
    // received at `received_ns`.
    let names = |start: i64, received_ns: i64| {
        (start * NS - NAMING_LEAD_NS..start * NS + hour_ns).contains(&received_ns)
    };
    let mut read = Read::default();
    let mut observed: BTreeMap<i64, Vec<i64>> = Default::default();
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
            Some((_, start, _, _)) => {
                observed.entry(*start).or_default().push(step);
                read.observed_rows.entry(*start).or_default().push(at);
            }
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
            .unwrap_or(i64::MAX);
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
            *first < start_ns - NAMING_LEAD_NS
                && *last >= start_ns.max(first_named) + ZERO_MARGIN_NS
        }) {
            Interval::ConfirmedZero
        } else {
            Interval::Unknown
        };
        read.intervals.insert(*start, interval);
    }
    // An unsupported interval is no observed one: its steps' rows are not
    // kept for it.
    read.observed_rows
        .retain(|start, _| matches!(read.intervals.get(start), Some(Interval::Observed(_))));
    // An hour that may hold a payment no anchor names is unknown, whether an
    // anchor named it or not: it is no zero, and its total is not known.
    for received_ns in unnamed_at {
        for ns in [received_ns, received_ns + NAMING_LEAD_NS] {
            let hour = ns.div_euclid(hour_ns) * hour_ns / NS;
            read.unnamed_hours.insert(hour);
            let interval = read.intervals.entry(hour).or_insert(Interval::Unknown);
            if *interval != Interval::Unsupported {
                *interval = Interval::Unknown;
                read.observed_rows.remove(&hour);
            }
        }
    }
    for (from, to, after_ns, before_ns) in breaks {
        let inside = |start: i64| {
            start * NS - NAMING_LEAD_NS <= before_ns && start * NS + ZERO_MARGIN_NS > after_ns
        };
        // Hours on the grid that may have settled in the gap and that no
        // anchor named (the recorder was down, REST with it): unknown too.
        let mut hour = ((after_ns - ZERO_MARGIN_NS).div_euclid(hour_ns) + 1) * hour_ns / NS;
        while hour * NS - NAMING_LEAD_NS <= before_ns {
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

/// The fields both rules fill, side by side.
fn assert_same(rows: &[HourRow], name: &str) {
    let fast = read_hours(rows);
    let slow = read_hours_reference(rows);
    assert_eq!(fast.intervals, slow.intervals, "{name}: intervals");
    assert_eq!(fast.gaps, slow.gaps, "{name}: gaps");
    assert_eq!(fast.unnamed, slow.unnamed, "{name}: unnamed");
    assert_eq!(
        fast.unnamed_hours, slow.unnamed_hours,
        "{name}: unnamed hours"
    );
    assert_eq!(
        fast.observed_rows, slow.observed_rows,
        "{name}: observed rows"
    );
    let zeros: Vec<i64> = fast
        .intervals
        .iter()
        .filter(|(_, interval)| **interval == Interval::ConfirmedZero)
        .map(|(start, _)| *start)
        .collect();
    let proved: Vec<i64> = fast.zero_proofs.keys().copied().collect();
    assert_eq!(proved, zeros, "{name}: every zero has its proving row");
    for (start, proved_ns) in &fast.zero_proofs {
        assert!(
            rows.iter()
                .any(|row| from_socket(row) && row.received_ns == *proved_ns),
            "{name}: the zero at {start} is proved by a socket row"
        );
        assert!(*proved_ns >= start * NS + ZERO_MARGIN_NS, "{name}: {start}");
    }
}

/// What a recorder might see over four hours from 08:00: a counter stepping
/// (or not, or back) at each hour, frames every two seconds with pauses,
/// restarts, and anchors that lag, lead, repeat, go missing or give another
/// interval, all drawn from `seed`.
fn random_seen(seed: u64) -> Vec<(i64, Seen)> {
    let mut rng = StdRng::seed_from_u64(seed);
    let hours = 4;
    // The counter after each hour's step (index 0: before 09:00).
    let mut counters = vec![100_i64];
    for _ in 0..hours {
        let last = *counters.last().unwrap();
        let step = match rng.random_range(0..6) {
            0 => 0,
            1 => -(last - 100),
            _ => rng.random_range(-9..=9),
        };
        counters.push(last + step);
    }
    // The second past 08:00 each hour's step shows on the socket.
    let steps_at: Vec<i64> = (1..=hours)
        .map(|hour| hour * 3_600 + rng.random_range(-70..30))
        .collect();
    let counter_at = |second: i64| {
        let passed = steps_at.iter().filter(|at| second >= **at).count();
        counters[passed]
    };
    let mut seen = Vec::new();
    let mut second = 0;
    while second < (hours + 1) * 3_600 {
        if rng.random_bool(0.002) {
            let pause = rng.random_range(10..900);
            if rng.random_bool(0.5) {
                seen.push((second * 1_000 + 900, Seen::Restart));
            }
            second += pause;
            continue;
        }
        seen.push((second * 1_000 + 500, Seen::Frame(counter_at(second))));
        second += 2;
    }
    for hour in 0..=hours {
        for _ in 0..rng.random_range(0..4) {
            let at = hour * 3_600 + rng.random_range(-30..1_800);
            // REST behind or ahead of the socket by up to 40 s.
            let shown = (at + rng.random_range(-40..40)).max(0);
            let start = EIGHT + shown.div_euclid(3_600) * 3_600;
            let what = if rng.random_bool(0.05) {
                Seen::AnchorEvery(start, counter_at(shown), 28_800)
            } else {
                Seen::Anchor(start, counter_at(shown))
            };
            seen.push((at.max(0) * 1_000 + 250, what));
        }
    }
    seen
}

#[test]
fn the_indexed_rule_reads_as_the_scanning_rule() {
    for (name, rows) in scenarios() {
        let rows: Vec<HourRow> = rows.iter().map(HourRow::from).collect();
        assert_same(&rows, &name);
        for cut in 0..=rows.len() {
            assert_same(&rows[..cut], &format!("{name} first {cut} rows"));
        }
    }
    let mut kinds = BTreeMap::new();
    for seed in 0..300 {
        let rows: Vec<HourRow> = record_scenario(EIGHT, random_seen(seed))
            .iter()
            .map(HourRow::from)
            .collect();
        assert_same(&rows, &format!("seed {seed}"));
        for interval in read_hours(&rows).intervals.values() {
            *kinds
                .entry(format!("{interval:?}").chars().take(8).collect::<String>())
                .or_insert(0) += 1;
        }
    }
    // The generator reaches every kind of interval.
    for kind in ["Observed", "Confirme", "Unknown", "Unsuppor"] {
        assert!(
            kinds.get(kind).copied().unwrap_or(0) > 0,
            "{kind}: {kinds:?}"
        );
    }
}
