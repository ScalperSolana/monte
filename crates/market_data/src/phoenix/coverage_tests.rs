//! Funding coverage per market: a `marketStatsV2` subscription that covers
//! some markets and not others, and its retries.

use super::stats_coverage::{ALERT_EVERY, Change, StatsCoverage, StatsState, backoff};
use super::tests::{ack_of, stats_ack};
use super::ws::HANDSHAKE_TIMEOUT;
use serde_json::json;
use tokio::time::{Duration, Instant};
fn owned(symbols: &[&str]) -> Vec<String> {
    symbols.iter().map(|symbol| (*symbol).to_owned()).collect()
}

/// The `error` frame Phoenix sends for a refused `marketStatsV2` subscribe,
/// echoing `symbols`.
fn refusal(symbols: &[&str]) -> String {
    json!({
        "channel": "error",
        "error": "Invalid subscription request",
        "code": 400,
        "subscription": {"channel": "marketStatsV2", "symbols": symbols},
    })
    .to_string()
}

/// SOL and BTC asked for, only SOL acked: BTC alone is missing, asked for
/// again on its own after the back-off, and covered by its first entry
/// after the retry's ack (the ack alone covers nothing).
#[test]
fn a_partial_ack_retries_only_the_missing_market() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    let changes = stats.on_ack(&ack_of(&stats_ack(&["SOL"])), start);
    assert_eq!(
        changes,
        [
            Change::Uncovered {
                symbols: owned(&["BTC"]),
                state: StatsState::Missing,
                reason: "marketStatsV2 acked for SOL only".to_owned(),
                retry_in: backoff(0),
            },
            Change::Covered {
                symbols: owned(&["SOL"]),
                how: "acked"
            }
        ]
    );
    assert!(stats.is_covered("SOL"));
    assert!(!stats.is_covered("BTC"));
    assert_eq!(stats.none_covered_for(start), None, "SOL is covered");

    let due = start + backoff(0);
    assert_eq!(
        stats.tick(due - Duration::from_millis(1)),
        (Vec::new(), None)
    );
    assert_eq!(stats.tick(due), (Vec::new(), Some(owned(&["BTC"]))));
    assert_eq!(stats.state("BTC"), Some(StatsState::Pending));
    assert_eq!(stats.tick(due), (Vec::new(), None), "one request at a time");
    assert_eq!(
        stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due),
        [Change::Acked {
            symbols: owned(&["BTC"]),
            how: "acked"
        }]
    );
    assert!(!stats.is_covered("BTC"), "acked, no entry yet");
    assert_eq!(
        stats.on_entry("BTC", Some("BTC"), due),
        Some(Change::Covered {
            symbols: owned(&["BTC"]),
            how: "its first entry since the ack arrived"
        })
    );
    assert!(stats.is_covered("BTC"));
    assert_eq!(
        stats.report(due),
        [format!(
            "PHOENIX funding: BTC: marketStatsV2 subscribed (its first entry since the ack arrived) after {}s uncovered and 1 retries; no funding was recorded for it before",
            backoff(0).as_secs()
        )]
    );
}

/// A refusal names its markets and leaves them refused; one for a retry of
/// BTC alone leaves SOL as it is. A timeout is not a refusal, and an ack
/// after it still subscribes its markets, which their entries then cover.
#[test]
fn refusal_timeout_and_late_ack_are_told_apart() {
    let start = Instant::now();
    let both = owned(&["SOL", "BTC"]);

    // Complete refusal.
    let mut stats = StatsCoverage::sent(&both, start);
    let changes = stats.on_error(&refusal(&["SOL", "BTC"]), start);
    let [
        Change::Uncovered {
            symbols,
            state: StatsState::Refused,
            reason,
            ..
        },
    ] = &changes[..]
    else {
        panic!("{changes:?}")
    };
    assert_eq!(symbols, &both);
    assert!(reason.contains("refused"), "{reason}");
    assert_eq!(stats.none_covered_for(start), Some(Duration::ZERO));
    // Both asked for again; this time SOL is acked and BTC refused alone.
    let retry_at = start + backoff(0);
    assert_eq!(stats.tick(retry_at).1, Some(both.clone()));
    let changes = stats.on_error(&refusal(&["BTC"]), retry_at);
    assert!(
        matches!(&changes[..], [Change::Uncovered { symbols, state: StatsState::Refused, .. }] if symbols == &owned(&["BTC"])),
        "{changes:?}"
    );
    assert_eq!(stats.state("SOL"), Some(StatsState::Pending), "untouched");
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), retry_at);
    assert_eq!(stats.state("SOL"), Some(StatsState::Subscribed));
    assert_eq!(stats.state("BTC"), Some(StatsState::Refused));
    // The retry's ack alone covers nothing; SOL's first entry does.
    assert!(!stats.is_covered("SOL"));
    assert!(stats.none_covered_for(retry_at).is_some());
    stats.on_entry("SOL", Some("BTC,SOL"), retry_at);
    assert_eq!(stats.none_covered_for(retry_at), None);
    // A refusal naming a covered market does not uncover it.
    assert!(matches!(
        &stats.on_error(&refusal(&["SOL"]), retry_at)[..],
        [Change::Noted(_)]
    ));
    assert!(stats.is_covered("SOL"));

    // A timeout, then a late ack.
    let mut stats = StatsCoverage::sent(&both, start);
    assert_eq!(stats.tick(start + HANDSHAKE_TIMEOUT), (Vec::new(), None));
    let overdue = start + HANDSHAKE_TIMEOUT + Duration::from_millis(1);
    let (changes, retry) = stats.tick(overdue);
    assert!(
        matches!(&changes[..], [Change::Uncovered { symbols, state: StatsState::TimedOut, .. }] if symbols == &both),
        "{changes:?}"
    );
    assert_eq!(retry, None);
    assert_eq!(stats.none_covered_for(overdue), Some(Duration::ZERO));
    let late = overdue + Duration::from_millis(100);
    assert_eq!(
        stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), late),
        [Change::Acked {
            symbols: owned(&["BTC", "SOL"]),
            how: "acked late"
        }]
    );
    // Covered by their entries, not by the late ack.
    assert!(stats.none_covered_for(late).is_some());
    for symbol in ["BTC", "SOL"] {
        assert!(matches!(
            stats.on_entry(symbol, Some("BTC,SOL"), late),
            Some(Change::Covered { .. })
        ));
    }
    assert_eq!(stats.none_covered_for(late), None);
    assert_eq!(
        stats.tick(late + backoff(0)),
        (Vec::new(), None),
        "no retry"
    );
}

/// Each retry of a market waits twice as long as the one before, up to
/// the cap, and a retry that is not acked in time times out like the
/// first subscribe.
#[test]
fn retries_back_off_to_a_cap() {
    assert_eq!(
        (0..6).map(backoff).collect::<Vec<_>>(),
        [500, 1_000, 2_000, 3_000, 3_000, 3_000].map(Duration::from_millis)
    );
    assert_eq!(backoff(u32::MAX), Duration::from_secs(3));
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["BTC"]), start);
    let mut now = start;
    let mut sent = Vec::new();
    let mut timed_out = Vec::new();
    while now < start + Duration::from_secs(20) {
        now += Duration::from_millis(100);
        let (changes, retry) = stats.tick(now);
        if !changes.is_empty() {
            timed_out.push(now);
        }
        if retry.is_some() {
            sent.push(now);
        }
    }
    // Each retry follows the timeout before it by the next back-off.
    let waits: Vec<Duration> = timed_out
        .iter()
        .zip(&sent)
        .map(|(timeout, retry)| *retry - *timeout)
        .collect();
    assert_eq!(&waits[..4], &(0..4).map(backoff).collect::<Vec<_>>()[..]);
}

/// Entries for a market whose subscription is not covered show its stats
/// are flowing: it is covered from then on, and its chain starts again.
/// Before the first ack, nothing has to start again.
#[test]
fn entries_cover_a_market_its_ack_left_out() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    assert_eq!(
        stats.on_entry("SOL", None, start),
        None,
        "before the first ack"
    );
    assert!(stats.is_covered("SOL"));
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), start);
    assert_eq!(stats.state("BTC"), Some(StatsState::Missing));
    assert_eq!(
        stats.on_entry("BTC", None, start),
        Some(Change::Covered {
            symbols: owned(&["BTC"]),
            how: "its entries arrived without an ack"
        })
    );
    assert_eq!(stats.on_entry("BTC", None, start), None);
    assert_eq!(stats.on_entry("ORCA", None, start), None, "not recorded");
    assert_eq!(stats.tick(start + backoff(0)), (Vec::new(), None));
}

/// While a market is uncovered the warning comes back every
/// [`ALERT_EVERY`], naming it, its state and its retries; it stops once the
/// market is covered.
#[test]
fn the_warning_repeats_while_a_market_is_uncovered() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), start);
    assert_eq!(stats.alert(start), None, "just warned about");
    let first = start + ALERT_EVERY;
    let alert = stats.alert(first).expect("repeated");
    assert!(
        alert.starts_with(
            "PHOENIX funding: WARNING: still not recorded for BTC (missing from the ack for 1s: marketStatsV2 acked for SOL only; 0 retries"
        ),
        "{alert}"
    );
    assert_eq!(stats.alert(first + Duration::from_millis(500)), None);
    // A retry goes out and is pending: still warned about.
    assert!(stats.tick(first).1.is_some());
    let alert = stats.alert(first + ALERT_EVERY).expect("repeated");
    assert!(alert.contains("a retry awaiting its ack"), "{alert}");
    stats.on_ack(&ack_of(&stats_ack(&["BTC"])), first + ALERT_EVERY);
    // Acked, no entry yet: still warned about.
    let alert = stats.alert(first + ALERT_EVERY * 2).expect("repeated");
    assert!(alert.contains("its retry acked, no entry yet"), "{alert}");
    stats.on_entry("BTC", Some("BTC"), first + ALERT_EVERY * 2);
    assert_eq!(stats.alert(first + ALERT_EVERY * 3), None, "covered");
}

/// The exit report names every market that was not covered at exit, or
/// was for a while, and how.
#[test]
fn the_exit_report_names_each_uncovered_market() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC", "ETH"]), start);
    assert_eq!(
        stats.report(start),
        [
            "PHOENIX funding: SOL: marketStatsV2 still awaiting its first ack at exit; no funding was recorded for it",
            "PHOENIX funding: BTC: marketStatsV2 still awaiting its first ack at exit; no funding was recorded for it",
            "PHOENIX funding: ETH: marketStatsV2 still awaiting its first ack at exit; no funding was recorded for it",
        ]
    );
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), start);
    let later = start + Duration::from_secs(7);
    assert_eq!(
        stats.report(later),
        [
            "PHOENIX funding: BTC: marketStatsV2 not subscribed at exit (missing from the ack: marketStatsV2 acked for SOL only); no funding recorded for its last 7s, 0 retries",
            "PHOENIX funding: ETH: marketStatsV2 not subscribed at exit (missing from the ack: marketStatsV2 acked for SOL only); no funding recorded for its last 7s, 0 retries",
        ]
    );
}
