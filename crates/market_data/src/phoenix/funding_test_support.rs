//! Funding scenarios for tests: what the recorder saw (stats frames, REST
//! anchors, restarts), fed through the real [`FundingTracker`], so a test
//! reads the rows the recorder itself writes, not rows made by hand. The
//! recorder's own funding tests and the research reader's tests read the
//! same scenarios.

use super::funding::{Anchor, FundingRow, FundingTracker, StatsEntry};
use super::tests::units;

pub(super) const NS: i64 = 1_000_000_000;
/// 08:00 and 09:00 UTC on the fixtures' day, Unix seconds.
pub(super) const EIGHT: i64 = 1_797_580_800;
pub(super) const NINE: i64 = 1_797_584_400;

/// What the recorder saw, in order, each at whole milliseconds since the
/// scenario's start.
#[derive(Clone, Debug)]
pub(super) enum Seen {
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
pub(super) fn every_second(from: i64, to: i64, counter: impl Fn(i64) -> i64) -> Vec<(i64, Seen)> {
    (from..=to)
        .map(|second| (second * 1_000 + 500, Seen::Frame(counter(second))))
        .collect()
}

/// Feed `seen` (sorted by time) to a SOL tracker with 900 s segments, as the
/// recorder would, starting at Unix second `origin`; every row, in order.
pub(super) fn record_scenario(origin: i64, seen: Vec<(i64, Seen)>) -> Vec<FundingRow> {
    record_market(origin, "SOL", seen)
}

/// [`record_scenario`] for the market `symbol`.
pub(super) fn record_market(
    origin: i64,
    symbol: &str,
    mut seen: Vec<(i64, Seen)>,
) -> Vec<FundingRow> {
    seen.sort_by_key(|(at, _)| *at);
    let mut tracker = FundingTracker::new(symbol, units(symbol));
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
                    symbol: symbol.to_owned(),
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
            Seen::Restart => tracker = FundingTracker::new(symbol, units(symbol)),
        }
    }
    rows
}

/// SOL's frames every second from 08:44 to `until` seconds past 08:00,
/// except from `pause_from` to `pause_to`, at `counter(second)`.
pub(super) fn frames_around_nine(
    pause_from: i64,
    pause_to: i64,
    until: i64,
    counter: impl Fn(i64) -> i64 + Copy,
) -> Vec<(i64, Seen)> {
    let mut seen = every_second(2_640, pause_from, counter);
    seen.extend(every_second(pause_to, until, counter));
    seen
}

const fn hour(n: i64) -> i64 {
    n * 3_600
}

/// Four hours from 08:00: 09:00 with REST behind the socket, 10:00 with
/// REST ahead of it, 11:00 a zero hour, and a restart across 12:00.
pub(super) fn four_hours() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// The socket pauses across 09:00 and 10:00 (08:59:50 to 10:00:40, missing
/// +7 and +9), and 29 s across 11:00 (+2 seen).
pub(super) fn two_hour_outage() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// The recorder itself is down from 08:59:55 to 11:00:40, REST with it.
pub(super) fn recorder_outage() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// A +7 at 09:00:02 the socket saw, with no anchor at all.
pub(super) fn unanchored_step() -> Vec<FundingRow> {
    let counter = |second: i64| if second < 3_602 { 54_014 } else { 54_021 };
    record_scenario(EIGHT, every_second(2_640, 3_700, counter))
}

/// The counter goes 100 to 107 at 09:00 and back to 100 at 10:00, and REST
/// is down from 08:50 until 10:00.
pub(super) fn repeated_counter() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// The counter goes 100, 107 at 09:00, 100 at 10:00 and 107 again at 11:00,
/// and REST is down from 09:15 until 11:00.
pub(super) fn revisited_counter() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// REST is down for the whole 09:00 hour while the socket runs and sees a
/// +7 at 09:00.
pub(super) fn rest_missed_hour() -> Vec<FundingRow> {
    let counter = |second: i64| if second < hour(1) + 2 { 100 } else { 107 };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        // REST is down from 08:50 until 10:00.
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 107)),
        (hour(2) * 1_000 + 903_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    record_scenario(EIGHT, seen)
}

/// The socket's +7 at 09:00 and REST naming 09:00 at 09:00:05 with `nine`
/// (the counter from before it), then down until 10:00.
pub(super) fn old_counter_at_nine(nine: Seen) -> Vec<FundingRow> {
    let counter = |second: i64| if second < hour(1) + 2 { 100 } else { 107 };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (hour(1) * 1_000 + 5_000, nine),
        (hour(2) * 1_000 + 5_000, Seen::Anchor(NINE + 3_600, 107)),
    ];
    seen.extend(every_second(0, hour(2) + 1_800, counter));
    record_scenario(EIGHT, seen)
}

/// REST is behind until 09:15 and then shows 110, after both a +7 at 09:00
/// and a +3 at 09:10.
pub(super) fn partly_named_hour() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// A +7 received at `step_second` past 08:00, REST naming 09:00 with 107 at
/// 09:00:05.
pub(super) fn step_near_nine(step_second: i64) -> Vec<FundingRow> {
    let counter = move |second: i64| if second < step_second { 100 } else { 107 };
    let mut seen = vec![
        (100, Seen::Anchor(EIGHT, 100)),
        (3_000_000, Seen::Anchor(EIGHT, 100)),
        (3_605_000, Seen::Anchor(NINE, 107)),
    ];
    seen.extend(every_second(2_640, 4_800, counter));
    record_scenario(EIGHT, seen)
}

/// A flat counter with frames stopping at `pause_from` seconds past 08:00
/// and back at 09:00:12, REST naming 09:00 at 09:00:20.
pub(super) fn paused_across_nine(pause_from: i64) -> Vec<FundingRow> {
    let flat = |_: i64| 54_014;
    let mut seen = frames_around_nine(pause_from, 3_612, 4_800, flat);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_620_000, Seen::Anchor(NINE, 54_014)));
    record_scenario(EIGHT, seen)
}

/// A flat counter with frames from 08:44 to `until` seconds past 08:00 and
/// the anchor naming 09:00 at `anchor_ms`.
pub(super) fn zero_hour(anchor_ms: i64, until: i64) -> Vec<FundingRow> {
    let flat = |_: i64| 54_014;
    let mut seen = frames_around_nine(3_599, 3_600, until, flat);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
    seen.push((anchor_ms, Seen::Anchor(NINE, 54_014)));
    record_scenario(EIGHT, seen)
}

/// +7 at 09:00 and -7 at 10:00 across an outage of the socket.
pub(super) fn offsetting_across_an_outage() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// +7 at 09:00 and -7 at 09:20, the socket running throughout.
pub(super) fn offsetting_within_an_hour() -> Vec<FundingRow> {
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
    record_scenario(EIGHT, seen)
}

/// Anchors naming 08:00, 09:00 and 10:00, and no socket row.
pub(super) fn only_anchors() -> Vec<FundingRow> {
    record_scenario(
        EIGHT,
        vec![
            (100, Seen::Anchor(EIGHT, 54_014)),
            (3_605_000, Seen::Anchor(NINE, 54_014)),
            (7_205_000, Seen::Anchor(NINE + 3_600, 54_021)),
        ],
    )
}

/// Frames until 08:30; anchors go on naming 09:00 and 10:00.
pub(super) fn anchors_after_the_socket_stopped() -> Vec<FundingRow> {
    let mut seen = every_second(0, 1_800, |_| 54_014);
    seen.push((100, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_605_000, Seen::Anchor(NINE, 54_014)));
    seen.push((7_205_000, Seen::Anchor(NINE + 3_600, 54_021)));
    record_scenario(EIGHT, seen)
}

/// A restart from 08:59:55 to 09:00:20, the counter moving from 54,014 to
/// `after` at 09:00:02.
pub(super) fn restart_across_nine(after: i64) -> Vec<FundingRow> {
    let counter = move |second: i64| if second < 3_602 { 54_014 } else { after };
    let mut seen = every_second(2_640, 3_590, counter);
    seen.push((3_595_000, Seen::Restart));
    seen.extend(every_second(3_620, 4_800, counter));
    seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_621_000, Seen::Anchor(NINE, after)));
    record_scenario(EIGHT, seen)
}

/// A flat counter across 09:00 with the anchor naming 09:00 as an interval
/// of 28,800 s.
pub(super) fn non_hourly_nine() -> Vec<FundingRow> {
    let flat = |_: i64| 54_014;
    let mut seen = frames_around_nine(3_599, 3_600, 4_800, flat);
    seen.push((3_000_000, Seen::Anchor(EIGHT, 54_014)));
    seen.push((3_605_000, Seen::AnchorEvery(NINE, 54_014, 28_800)));
    record_scenario(EIGHT, seen)
}

/// Every scenario above, by name.
pub(super) fn scenarios() -> Vec<(String, Vec<FundingRow>)> {
    let mut all = vec![
        ("four_hours".to_owned(), four_hours()),
        ("two_hour_outage".to_owned(), two_hour_outage()),
        ("recorder_outage".to_owned(), recorder_outage()),
        ("unanchored_step".to_owned(), unanchored_step()),
        ("repeated_counter".to_owned(), repeated_counter()),
        ("revisited_counter".to_owned(), revisited_counter()),
        ("rest_missed_hour".to_owned(), rest_missed_hour()),
        (
            "old_counter_at_nine".to_owned(),
            old_counter_at_nine(Seen::Anchor(NINE, 100)),
        ),
        (
            "old_counter_at_nine_non_hourly".to_owned(),
            old_counter_at_nine(Seen::AnchorEvery(NINE, 100, 28_800)),
        ),
        ("partly_named_hour".to_owned(), partly_named_hour()),
        ("step_59_5_s_early".to_owned(), step_near_nine(3_540)),
        ("step_60_5_s_early".to_owned(), step_near_nine(3_539)),
        ("paused_25_s".to_owned(), paused_across_nine(3_587)),
        ("stalled_32_s".to_owned(), paused_across_nine(3_580)),
        ("zero_rest_ahead".to_owned(), zero_hour(3_600_200, 4_800)),
        ("zero_rest_behind".to_owned(), zero_hour(4_470_000, 4_800)),
        (
            "zero_rest_behind_longer".to_owned(),
            zero_hour(4_470_000, 5_700),
        ),
        ("zero_frames_stop".to_owned(), zero_hour(3_605_000, 3_630)),
        (
            "offsetting_across_an_outage".to_owned(),
            offsetting_across_an_outage(),
        ),
        (
            "offsetting_within_an_hour".to_owned(),
            offsetting_within_an_hour(),
        ),
        ("only_anchors".to_owned(), only_anchors()),
        (
            "anchors_after_the_socket_stopped".to_owned(),
            anchors_after_the_socket_stopped(),
        ),
        ("restart_stepping".to_owned(), restart_across_nine(54_021)),
        ("restart_flat".to_owned(), restart_across_nine(54_014)),
        ("non_hourly_nine".to_owned(), non_hourly_nine()),
    ];
    all.sort_by(|left, right| left.0.cmp(&right.0));
    all
}
