//! Funding coverage per market: a `marketStatsV2` subscription that covers
//! some markets and not others, and its retries.

use super::config::MarketConfig;
use super::funding::{FundingRow, FundingTracker, RowKind, StatsEntry};
use super::funding_tests::{
    BTC_VIEW_BEFORE, Interval, SOL_VIEW_BEFORE, ack_of, funding_segments, read_hours,
    row_from_avro, stats_frames,
};
use super::funding_writer::{Checked, FAILING, FundingSpec, FundingWriter};
use super::stats_coverage::{ALERT_EVERY, Change, StatsCoverage, StatsState, backoff};
use super::tests::{
    ClientLog, Step, acks, book_frame, definition, market_rows, market_segments, phoenix_socket,
    rows, run_phoenix_with_views, sends, stats_ack, units,
};
use super::ws::HANDSHAKE_TIMEOUT;
use crate::recorder_common::now_timestamp_ns;
use apache_avro::{Codec, Schema};
use serde_json::{Value as JsonValue, json};
use std::path::Path;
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
/// again on its own after the back-off, and covered by the retry's ack.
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
        [Change::Covered {
            symbols: owned(&["BTC"]),
            how: "acked"
        }]
    );
    assert!(stats.is_covered("BTC"));
    assert_eq!(
        stats.report(due),
        [format!(
            "PHOENIX funding: BTC: marketStatsV2 subscribed (acked) after {}s uncovered and 1 retries; no funding was recorded for it before",
            backoff(0).as_secs()
        )]
    );
}

/// A refusal names its markets and leaves them refused; one for a retry of
/// BTC alone leaves SOL as it is. A timeout is not a refusal, and an ack
/// after it still covers its markets.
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
        [Change::Covered {
            symbols: owned(&["BTC", "SOL"]),
            how: "acked late"
        }]
    );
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

/// Phoenix may send one update twice once two subscriptions cover a market
/// (a late ack and its retry both taken): the copies, in step and lagging,
/// write one seed and one step.
#[test]
fn entries_from_two_subscriptions_write_one_step() {
    let entry = |counter: i64, slot: i64| StatsEntry {
        counter,
        venue_ns: slot * 1_000_000_000,
        slot: Some(slot),
        slot_index: Some(3),
        mark_price: Some("55.39".to_owned()),
        mark_price_slot: Some(slot - 1),
        oracle_price: None,
    };
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let mut rows: Vec<FundingRow> = Vec::new();
    let base = 1_797_584_400_000_000_000;
    // (slot, counter) as the two streams deliver them: the second repeats
    // each entry, at once or after the next one.
    for (at, (slot, counter)) in [
        (10, 54_014),
        (10, 54_014),
        (11, 54_014),
        (12, 54_021),
        (11, 54_014),
        (12, 54_021),
        (13, 54_021),
        (13, 54_021),
    ]
    .into_iter()
    .enumerate()
    {
        let received = base + at as i64 * 500_000_000;
        rows.extend(
            tracker
                .on_stats(&entry(counter, slot), received, base)
                .unwrap(),
        );
    }
    let kinds: Vec<RowKind> = rows.iter().map(|row| row.kind).collect();
    assert_eq!(kinds, [RowKind::SegmentSeed, RowKind::CumulativeStep]);
    assert_eq!(rows[1].step, Some(7));
    assert_eq!((tracker.duplicates(), tracker.stepped_back()), (3, 1));
}

/// A stats frame of the 09:00 capture holding only `symbols`' entries.
fn only(frame: &str, symbols: &[&str]) -> String {
    let mut frame: JsonValue = serde_json::from_str(frame).unwrap();
    frame["symbols"] = json!(symbols);
    frame["stats"]
        .as_array_mut()
        .unwrap()
        .retain(|entry| symbols.contains(&entry["symbol"].as_str().unwrap()));
    frame.to_string()
}

fn funding_rows(root: &Path, market_dir: &str) -> Vec<FundingRow> {
    funding_segments(root, market_dir)
        .iter()
        .flat_map(|path| rows(path))
        .map(|row| row_from_avro(&row))
        .collect()
}

fn books(slot: u64) -> Vec<Step> {
    vec![
        Step::Send(book_frame("SOL", slot, 0, "[[55.71,1.0]]", "[]")),
        Step::Send(book_frame("BTC", slot, 0, "[[44698.0,0.001]]", "[]")),
    ]
}

fn market_views() -> Vec<(String, JsonValue)> {
    [("SOL", SOL_VIEW_BEFORE), ("BTC", BTC_VIEW_BEFORE)]
        .into_iter()
        .map(|(symbol, view)| {
            (
                format!("/v1/view/exchange/market/{symbol}"),
                serde_json::from_str(view).unwrap(),
            )
        })
        .collect()
}

/// SOL and BTC asked for, only SOL acked. SOL's funding and both books are
/// recorded; BTC's anchors are fetched but not written, so no hour of BTC
/// reads as covered. BTC is asked for again on its own, and once acked,
/// its first frame is a new baseline: a seed that starts a chain, with no
/// step from anything before it.
#[test]
fn a_partial_stats_ack_records_sol_and_retries_btc_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = stats_frames();
    let sent: ClientLog = ClientLog::default();
    let mut steps = sends(acks(&["SOL", "BTC"]));
    steps.pop();
    steps.push(Step::Send(stats_ack(&["SOL"])));
    for (slot, frame) in (1..).zip(&frames[..4]) {
        steps.extend(books(slot));
        steps.push(Step::Send(only(&frame.1, &["SOL"])));
        steps.push(Step::Wait(Duration::from_millis(150)));
    }
    // The retry comes on the first tick after the back-off.
    steps.push(Step::Receive(sent.clone(), Duration::from_secs(2)));
    steps.push(Step::Send(stats_ack(&["BTC"])));
    // BTC's first frame is after its counter moved (93,645 to 93,701).
    for (slot, frame) in (10..).zip(&frames[8..11]) {
        steps.extend(books(slot));
        steps.push(Step::Send(only(&frame.1, &["BTC"])));
        steps.push(Step::Wait(Duration::from_millis(150)));
    }
    steps.push(Step::Receive(sent.clone(), Duration::from_millis(1_200)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_partial",
        &["SOL", "BTC"],
        &ws_url,
        &[],
        market_views(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 7);
            assert_eq!(market_rows(root, "BTCUSDCP").len(), 7);
            assert_eq!(
                *sent.lock().unwrap(),
                [
                    json!({"type":"subscribe","subscription":{"channel":"marketStatsV2","symbols":["BTC"]}})
                ],
                "one retry, for BTC alone"
            );
            let sol = funding_rows(root, "SOLUSDCP");
            let kinds: Vec<RowKind> = sol.iter().map(|row| row.kind).collect();
            assert!(kinds.contains(&RowKind::SegmentSeed), "{kinds:?}");
            assert!(kinds.contains(&RowKind::IntervalAnchor), "{kinds:?}");
            // Nothing before BTC's first frame, its anchor included; after
            // it, at most an anchor if a (36 s test) hour began.
            let btc = funding_rows(root, "BTCUSDCP");
            let seed = btc.first().expect("BTC's seed");
            assert_eq!(
                (seed.kind, seed.counter, seed.chain_continues, seed.step),
                (RowKind::SegmentSeed, 93_701, Some(false), None),
                "{btc:?}"
            );
            assert!(
                btc[1..]
                    .iter()
                    .all(|row| row.kind == RowKind::IntervalAnchor),
                "{btc:?}"
            );
            let read = read_hours(&btc);
            assert!(
                read.intervals
                    .values()
                    .all(|interval| *interval == Interval::Unknown),
                "{:?}",
                read.intervals
            );
            assert!(read.gaps.is_empty() && read.unnamed.is_empty());
        },
    );
}

/// No `marketStatsV2` ack in time, then a late one before the retry: the
/// market is covered from it, no retry is sent, and its first frame is a
/// new baseline.
#[test]
fn a_late_stats_ack_turns_funding_on_without_a_retry() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = stats_frames();
    let sent: ClientLog = ClientLog::default();
    let mut steps = sends(acks(&["SOL"]));
    steps.pop();
    // Past the 2 s ack deadline, seen on the 2 s tick, and before the retry
    // the 3 s tick would send. Then only books until past that tick: the
    // ack alone must turn funding on, not the frames after it.
    for slot in 1..=12 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(200)));
    }
    steps.push(Step::Send(stats_ack(&["SOL"])));
    for slot in 13..=18 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(200)));
    }
    for (slot, frame) in (20..).zip(&frames[..3]) {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Send(only(&frame.1, &["SOL"])));
        steps.push(Step::Wait(Duration::from_millis(200)));
    }
    steps.push(Step::Receive(sent.clone(), Duration::from_millis(1_500)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_late_ack",
        &["SOL"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert!(sent.lock().unwrap().is_empty(), "{:?}", sent.lock());
            let sol = funding_rows(root, "SOLUSDCP");
            assert_eq!(sol.len(), 1, "{sol:?}");
            assert_eq!(
                (sol[0].kind, sol[0].chain_continues),
                (RowKind::SegmentSeed, Some(false))
            );
        },
    );
}

// ---------------------------------------------------------------------------
// Funding writer failures
// ---------------------------------------------------------------------------

/// A seed row for SOL received at `received_ns`.
fn seed_at(received_ns: i64) -> Vec<FundingRow> {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let entry = StatsEntry {
        counter: 54_014,
        venue_ns: received_ns,
        slot: Some(1),
        slot_index: Some(0),
        mark_price: None,
        mark_price_slot: None,
        oracle_price: None,
    };
    tracker.on_stats(&entry, received_ns, received_ns).unwrap()
}

/// Rows already queued are on disk, or the writer has failed on them.
fn settle() {
    std::thread::sleep(std::time::Duration::from_millis(150));
}

/// A writer that fails degrades its market: rows are dropped, the warning
/// repeats, a new writer is opened after the back-off (and degraded again
/// if it fails too), and only a row written by a new writer ends it. The
/// exit report gives the span with no rows.
#[test]
fn a_failed_funding_writer_stays_degraded_until_a_reopened_one_writes() {
    let root = std::env::temp_dir().join(format!("phoenix_funding_writer_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let schema: &'static Schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phoenix_funding.avsc")).unwrap(),
    ));
    let market = MarketConfig::from_definition(&definition("SOL")).unwrap();
    let dir = root.join("funding").join(&market.market_dir);
    let spec = FundingSpec {
        schema,
        codec: Codec::Null,
        data_dir: root.clone(),
        market,
        segment_duration: Some(Duration::from_secs(900)),
        stop: Default::default(),
        timed_flush: None,
    };
    let now_ns = || now_timestamp_ns().unwrap();
    let mut writer = FundingWriter::open(spec, now_ns()).unwrap();
    writer.hold(seed_at(now_ns()));
    writer.release();
    settle();
    writer.close_expired(now_ns());
    assert!(!writer.degraded());
    assert_eq!(writer.report(), None);

    FAILING.lock().unwrap().push(dir.clone());
    writer.hold(seed_at(now_ns()));
    writer.release();
    settle();
    writer.close_expired(now_ns());
    let failed = Instant::now();
    assert!(writer.degraded());
    // Rows are dropped while there is no writer.
    writer.hold(seed_at(now_ns()));
    writer.release();
    assert_eq!(
        writer.check(failed, now_ns()),
        Checked::default(),
        "no reopen before the back-off, and just warned"
    );
    let checked = writer.check(failed + ALERT_EVERY, now_ns());
    assert!(checked.reopened);
    assert!(checked.log[0].contains("opened a new funding writer (try 1)"));
    assert!(
        checked.log[1].contains("WARNING: funding still not recorded, since"),
        "{:?}",
        checked.log
    );
    assert!(writer.degraded(), "a reopen is not a write");
    // The new writer fails too.
    writer.hold(seed_at(now_ns()));
    writer.release();
    settle();
    writer.close_expired(now_ns());
    assert!(writer.degraded());
    let checked = writer.check(Instant::now(), now_ns());
    assert!(!checked.reopened, "the back-off doubled");

    FAILING.lock().unwrap().retain(|failing| *failing != dir);
    let checked = writer.check(Instant::now() + backoff(1), now_ns());
    assert!(checked.reopened);
    assert!(writer.degraded());
    writer.hold(seed_at(now_ns()));
    writer.release();
    settle();
    let checked = writer.check(Instant::now(), now_ns());
    assert!(
        checked.log[0].contains("funding writes resumed after")
            && checked.log[0].contains("which reads as a gap"),
        "{:?}",
        checked.log
    );
    assert!(!writer.degraded());
    let report = writer.report().unwrap();
    assert!(
        report.starts_with(
            "PHOENIX SOL: funding writer failed 2 times; funding not recorded from 20"
        ),
        "{report}"
    );
    assert!(!report.contains("still degraded"), "{report}");

    // Once more, closing right after the reopened writer's first row: the
    // close waits for it, so the market is not degraded at exit.
    FAILING.lock().unwrap().push(dir.clone());
    writer.hold(seed_at(now_ns()));
    writer.release();
    settle();
    writer.close_expired(now_ns());
    assert!(writer.degraded());
    FAILING.lock().unwrap().retain(|failing| *failing != dir);
    assert!(
        writer.check(Instant::now() + backoff(0), now_ns()).reopened,
        "the back-off starts over after a recovery"
    );
    writer.hold(seed_at(now_ns()));
    writer.release();
    writer.close();
    assert!(!writer.degraded());
    let report = writer.report().unwrap();
    assert!(
        report.contains("failed 3 times; funding not recorded from")
            && report.matches(", and from ").count() == 1
            && !report.contains("still degraded"),
        "{report}"
    );
    // Each writer's row, and none of those sent while degraded.
    let written: Vec<FundingRow> = crate::test_env::segment_files(&dir)
        .iter()
        .flat_map(|path| rows(path))
        .map(|row| row_from_avro(&row))
        .collect();
    assert_eq!(written.len(), 3, "{written:?}");
    let _ = std::fs::remove_dir_all(&root);
}

/// The stats frames of the 09:00 capture holding `symbols`' entries, the
/// last one repeated at later slots to make `count` frames.
fn frames_for(symbols: &[&str], count: usize) -> Vec<String> {
    let frames = stats_frames();
    (0..count)
        .map(|index| {
            let source = &frames[index.min(frames.len() - 1)].1;
            let mut frame: JsonValue = serde_json::from_str(&only(source, symbols)).unwrap();
            if index >= frames.len() {
                frame["slot"] = json!(482_946_600 + index);
            }
            frame.to_string()
        })
        .collect()
}

fn funding_dir(name: &str, market_dir: &str) -> std::path::PathBuf {
    std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("market_data/phoenix/funding")
        .join(market_dir)
}

fn finalized(segments: &[std::path::PathBuf]) -> bool {
    !segments.is_empty()
        && segments
            .iter()
            .all(|path| path.file_stem().unwrap().to_str().unwrap().contains('_'))
}

/// A funding writer that fails as the run ends says so: no new writer is
/// tried, and the exit report lists the market as degraded at exit.
#[test]
fn a_funding_writer_that_fails_at_exit_is_not_retried() {
    let root = std::env::temp_dir().join(format!("phoenix_funding_exit_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let schema: &'static Schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phoenix_funding.avsc")).unwrap(),
    ));
    let market = MarketConfig::from_definition(&definition("ETH")).unwrap();
    let dir = root.join("funding").join(&market.market_dir);
    let spec = FundingSpec {
        schema,
        codec: Codec::Null,
        data_dir: root.clone(),
        market,
        segment_duration: Some(Duration::from_secs(900)),
        stop: Default::default(),
        timed_flush: None,
    };
    let now_ns = || now_timestamp_ns().unwrap();
    let mut writer = FundingWriter::open(spec, now_ns()).unwrap();
    FAILING.lock().unwrap().push(dir.clone());
    writer.begin_exit();
    writer.hold(seed_at(now_ns()));
    let line = writer.close().expect("the close fails");
    FAILING.lock().unwrap().retain(|failing| *failing != dir);
    assert!(
        line.contains("funding writer failed while the run was ending")
            && !line.contains("trying a new writer"),
        "{line}"
    );
    assert!(writer.degraded());
    let checked = writer.check(Instant::now() + backoff(0) * 2, now_ns());
    assert!(!checked.reopened, "no new writer once the run is ending");
    let report = writer.report().unwrap();
    assert!(report.contains("still degraded at exit"), "{report}");
    let _ = std::fs::remove_dir_all(&root);
}

/// SOL's funding writer fails mid-run, across the 09:00 step: BTC's funding
/// and both books go on and close cleanly. SOL gets a new writer once
/// writes succeed again, and its first row there is a seed that does not
/// continue the chain, so the step it missed reads as a gap of +7, not as
/// a payment.
#[test]
fn one_failed_funding_writer_leaves_the_rest_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let name = "phoenix_funding_writer_one";
    let sol_dir = funding_dir(name, "SOLUSDCP");
    let frames = frames_for(&["SOL", "BTC"], 26);
    let mut steps = sends(acks(&["SOL", "BTC"]));
    for (slot, frame) in (1..).zip(&frames) {
        if slot == 4 {
            let dir = sol_dir.clone();
            steps.push(Step::Do(Box::new(move || {
                FAILING.lock().unwrap().push(dir)
            })));
        }
        if slot == 11 {
            let dir = sol_dir.clone();
            steps.push(Step::Do(Box::new(move || {
                FAILING.lock().unwrap().retain(|failing| *failing != dir);
            })));
        }
        steps.extend(books(slot));
        steps.push(Step::Send(frame.clone()));
        steps.push(Step::Wait(Duration::from_millis(150)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix_with_views(
        &runtime,
        name,
        &["SOL", "BTC"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            for market in ["SOLUSDCP", "BTCUSDCP"] {
                assert_eq!(market_rows(root, market).len(), 26, "{market}");
                assert!(finalized(&market_segments(root, market)), "{market}");
            }
            let btc = funding_rows(root, "BTCUSDCP");
            let kinds: Vec<RowKind> = btc.iter().map(|row| row.kind).collect();
            assert_eq!(kinds, [RowKind::SegmentSeed, RowKind::CumulativeStep]);
            assert_eq!(btc[1].step, Some(56));

            let sol = funding_rows(root, "SOLUSDCP");
            let seen: Vec<_> = sol
                .iter()
                .map(|row| (row.kind, row.counter, row.chain_continues))
                .collect();
            assert_eq!(
                seen,
                [
                    (RowKind::SegmentSeed, 54_014, Some(false)),
                    (RowKind::SegmentSeed, 54_021, Some(false)),
                ]
            );
            let read = read_hours(&sol);
            assert_eq!(read.gaps.len(), 1, "{:?}", read.gaps);
            assert_eq!(read.gaps[0].total, 7);
            // The new writer's file starts when it opened, after the failed
            // one's last row: no two files overlap.
            let segments = funding_segments(root, "SOLUSDCP");
            assert!(finalized(&segments), "{segments:?}");
            let windows: Vec<(i64, i64)> = segments
                .iter()
                .map(|path| {
                    let stem = path.file_stem().unwrap().to_str().unwrap();
                    let (start, end) = stem.split_once('_').unwrap();
                    (start.parse().unwrap(), end.parse().unwrap())
                })
                .collect();
            assert!(
                windows.windows(2).all(|pair| pair[0].1 <= pair[1].0),
                "{windows:?}"
            );
        },
    );
}

/// The funding directories of BTC and ETH cannot be created: both writers
/// fail on their first row, SOL's funding and all three books go on, and
/// once the directories can be made each market's first row is a seed
/// that starts a chain, after the step it missed.
#[test]
fn two_failed_funding_writers_recover_on_their_own() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let name = "phoenix_funding_writer_two";
    let blocked: Vec<_> = ["BTCUSDCP", "ETHUSDCP"]
        .into_iter()
        .map(|market| funding_dir(name, market))
        .collect();
    let frames = frames_for(&["SOL", "BTC", "ETH"], 24);
    let block = blocked.clone();
    let mut steps = vec![Step::Do(Box::new(move || {
        for path in &block {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"not a directory").unwrap();
        }
    }))];
    steps.extend(sends(acks(&["SOL", "BTC", "ETH"])));
    for (slot, frame) in (1..).zip(&frames) {
        if slot == 11 {
            let unblock = blocked.clone();
            steps.push(Step::Do(Box::new(move || {
                for path in &unblock {
                    std::fs::remove_file(path).unwrap();
                }
            })));
        }
        steps.extend(books(slot));
        steps.push(Step::Send(book_frame(
            "ETH",
            slot,
            0,
            "[[1550.9,0.01]]",
            "[]",
        )));
        steps.push(Step::Send(frame.clone()));
        steps.push(Step::Wait(Duration::from_millis(150)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC", "ETH"], steps, true));
    run_phoenix_with_views(
        &runtime,
        name,
        &["SOL", "BTC", "ETH"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            for market in ["SOLUSDCP", "BTCUSDCP", "ETHUSDCP"] {
                assert_eq!(market_rows(root, market).len(), 24, "{market}");
                assert!(finalized(&market_segments(root, market)), "{market}");
            }
            let kinds = |market| -> Vec<(RowKind, i64, Option<bool>)> {
                funding_rows(root, market)
                    .iter()
                    .map(|row| (row.kind, row.counter, row.chain_continues))
                    .collect()
            };
            assert_eq!(
                kinds("SOLUSDCP"),
                [
                    (RowKind::SegmentSeed, 54_014, Some(false)),
                    (RowKind::CumulativeStep, 54_021, Some(true)),
                ]
            );
            assert_eq!(
                kinds("BTCUSDCP"),
                [(RowKind::SegmentSeed, 93_701, Some(false))]
            );
            assert_eq!(
                kinds("ETHUSDCP"),
                [(RowKind::SegmentSeed, -15_313, Some(false))]
            );
        },
    );
}

/// Stats frames without a `slotIndex`, or without a `slot`, are recorded,
/// not skipped as unreadable: the 09:00 step across them is written for
/// SOL and BTC as a payment, with the part Phoenix did not send null, and
/// both books go on.
#[test]
fn stats_frames_without_a_slot_or_index_keep_their_funding() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let counter_of = |frame: &JsonValue, symbol: &str| {
        frame["stats"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["symbol"] == symbol)
            .unwrap()["cumulativeFundingQuoteLotsPerBaseLot"]
            .clone()
    };
    let mut frames: Vec<JsonValue> = frames_for(&["SOL", "BTC"], 12)
        .iter()
        .map(|text| serde_json::from_str(text).unwrap())
        .collect();
    let step = frames
        .iter()
        .position(|frame| counter_of(frame, "SOL") != counter_of(&frames[0], "SOL"))
        .expect("the 09:00 step");
    assert!(step >= 2, "{step}");
    // The frame before the step has no slotIndex, the step's has no slot,
    // and the one before those has a null slotIndex.
    frames[step - 2]["slotIndex"] = JsonValue::Null;
    frames[step - 1]
        .as_object_mut()
        .unwrap()
        .remove("slotIndex");
    frames[step].as_object_mut().unwrap().remove("slot");
    let mut steps = sends(acks(&["SOL", "BTC"]));
    for (slot, frame) in (1..).zip(&frames) {
        steps.extend(books(slot));
        steps.push(Step::Send(frame.to_string()));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix_with_views(
        &runtime,
        "phoenix_stats_without_keys",
        &["SOL", "BTC"],
        &ws_url,
        &[],
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            for (market, step_size) in [("SOLUSDCP", 7), ("BTCUSDCP", 56)] {
                assert_eq!(market_rows(root, market).len(), 12, "{market}");
                let funding = funding_rows(root, market);
                let seen: Vec<_> = funding
                    .iter()
                    .map(|row| (row.kind, row.chain_continues))
                    .collect();
                assert_eq!(
                    seen,
                    [
                        (RowKind::SegmentSeed, Some(false)),
                        (RowKind::CumulativeStep, Some(true)),
                    ],
                    "{market}"
                );
                let paid = &funding[1];
                assert_eq!(paid.step, Some(step_size), "{market}");
                assert_eq!(paid.slot, None, "{market}: the step frame had no slot");
                assert!(paid.slot_index.is_some(), "{market}");
                let read = read_hours(&funding);
                assert!(read.gaps.is_empty(), "{market}: {:?}", read.gaps);
            }
        },
    );
}
