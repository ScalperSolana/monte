//! A `marketStatsV2` retry's ack against the entries that follow it: only an
//! accepted entry brings an uncovered market's funding back, never the ack
//! alone.

use super::stats_coverage::{Accept, Change, StatsCoverage, StatsState, backoff};
use super::tests::ack_of;
use super::tests::stats_ack;
use tokio::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(2);
const SHARED: Option<&str> = Some("BTC,SOL");
const MS: Duration = Duration::from_millis(1);

fn owned(symbols: &[&str]) -> Vec<String> {
    symbols.iter().map(|symbol| (*symbol).to_owned()).collect()
}

fn covers(changes: &[Change], symbol: &str) -> bool {
    changes.iter().any(|change| {
        matches!(change, Change::Covered { symbols, .. } if symbols.iter().any(|s| s == symbol))
    })
}

/// SOL and BTC acked and heard from at `start`; BTC then goes silent while
/// SOL goes on, and its retry is sent alone. Returns when it was sent.
fn btc_silent_and_retried(stats: &mut StatsCoverage, start: Instant) -> Instant {
    stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    for symbol in ["SOL", "BTC"] {
        stats.on_entry(symbol, SHARED, start);
    }
    let silent = start + LIMIT + MS;
    stats.on_entry("SOL", SHARED, silent);
    let (changes, _) = stats.tick(silent);
    assert!(
        matches!(
            &changes[..],
            [Change::Uncovered {
                state: StatsState::Silent,
                ..
            }]
        ),
        "{changes:?}"
    );
    let due = silent + backoff(0);
    stats.on_entry("SOL", SHARED, due);
    assert_eq!(stats.tick(due).1, Some(owned(&["BTC"])));
    due
}

/// The retry of a silent market is acked: nothing says it is covered, its
/// funding is not recorded, the warning still names it, and the exit report
/// says it is not recorded. Its first entry on its own stream covers it, and
/// that is the change the recorder logs and starts the chain on.
#[test]
fn a_silent_markets_retry_ack_alone_does_not_cover_it() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start).silent_after(LIMIT);
    let due = btc_silent_and_retried(&mut stats, start);
    let acked = stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due);
    assert!(!covers(&acked, "BTC"), "the ack alone: {acked:?}");
    assert!(!stats.is_covered("BTC"));
    let alert = stats
        .alert(due + super::stats_coverage::ALERT_EVERY)
        .expect("BTC is still uncovered");
    assert!(alert.contains("its retry acked, no entry yet"), "{alert}");
    let report = stats.report(due + MS);
    assert!(
        report
            .iter()
            .any(|line| line.contains("BTC") && line.contains("not recorded at exit")),
        "{report:?}"
    );
    // An entry of BTC from the old shared stream is ignored and covers
    // nothing.
    assert!(matches!(stats.accepts("BTC", SHARED), Accept::Ignore(_)));
    assert!(!stats.is_covered("BTC"));
    // Its first entry on its own stream does.
    assert_eq!(stats.accepts("BTC", Some("BTC")), Accept::Take);
    let entry = stats.on_entry("BTC", Some("BTC"), due + MS * 2);
    assert!(
        matches!(&entry, Some(Change::Covered { symbols, .. }) if symbols == &owned(&["BTC"])),
        "{entry:?}"
    );
    assert!(stats.is_covered("BTC"));
    let report = stats.report(due + MS * 3);
    assert!(
        report.iter().any(|line| line.contains("BTC")
            && line.contains("1 recoveries")
            && line.ends_with("recorded at exit")),
        "{report:?}"
    );
    // A later entry changes nothing.
    assert_eq!(stats.on_entry("BTC", Some("BTC"), due + MS * 4), None);
}

/// A market left out of the first ack is retried; the retry's ack alone
/// does not cover it either (none of its anchors are written), and its
/// first entry does.
#[test]
fn a_missing_markets_retry_ack_alone_does_not_cover_it() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), start);
    assert_eq!(stats.state("BTC"), Some(StatsState::Missing));
    let due = start + backoff(0);
    assert_eq!(stats.tick(due).1, Some(owned(&["BTC"])));
    let acked = stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due);
    assert!(!covers(&acked, "BTC"), "the ack alone: {acked:?}");
    assert!(!stats.is_covered("BTC"), "anchors stay unwritten");
    let report = stats.report(due + MS);
    assert!(
        !report
            .iter()
            .any(|line| line.contains("BTC: marketStatsV2 subscribed")),
        "{report:?}"
    );
    let entry = stats.on_entry("BTC", Some("BTC"), due + MS);
    assert!(
        matches!(&entry, Some(Change::Covered { symbols, .. }) if symbols == &owned(&["BTC"])),
        "{entry:?}"
    );
    assert!(stats.is_covered("BTC"));
}

/// The first subscribe's ack, in time, still covers its markets: nothing
/// was lost before it, and their first frames start the chains.
#[test]
fn the_first_subscribes_ack_covers_its_markets() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    let changes = stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    assert!(
        covers(&changes, "SOL") && covers(&changes, "BTC"),
        "{changes:?}"
    );
    assert!(stats.is_covered("SOL") && stats.is_covered("BTC"));
}

/// Every market silent and each retry acked: no ack stops the clock that
/// ends the run, and no ack is logged as coverage.
#[test]
fn acks_of_every_markets_retry_cover_nothing() {
    let start = Instant::now();
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start).silent_after(LIMIT);
    stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    for symbol in ["SOL", "BTC"] {
        stats.on_entry(symbol, SHARED, start);
    }
    let silent = start + LIMIT + MS;
    stats.tick(silent);
    let due = silent + backoff(0);
    for symbol in ["SOL", "BTC"] {
        assert_eq!(stats.tick(due).1, Some(owned(&[symbol])));
        let acked = stats.on_ack(&ack_of(&stats_ack(&[symbol])), due);
        assert!(!covers(&acked, symbol), "{acked:?}");
    }
    assert!(!stats.any_covered());
    assert!(stats.none_covered_for(due).is_some());
}
