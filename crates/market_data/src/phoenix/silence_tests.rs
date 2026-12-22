//! A market whose `marketStatsV2` entries stop while it is subscribed: it
//! is uncovered, asked for alone, and its entries are then taken only from
//! its own stream.

use super::funding::{Anchor, FundingRow, FundingTracker, RowKind, StatsEntry, parse_stats};
use super::funding_tests::{
    Gap, Interval, ack_of, funding_segments, read_hours, row_from_avro, stats_frames,
};
use super::mark_tests::mark_rows;
use super::stats_coverage::{Accept, Change, StatsCoverage, StatsState, backoff, stream_tag};
use super::tests::{
    ClientLog, Step, acks, book_frame, market_rows, phoenix_socket, rows, run_phoenix, sends,
    stats_ack, units,
};
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(2);
const SHARED: Option<&str> = Some("BTC,SOL");
const MS: Duration = Duration::from_millis(1);

fn owned(symbols: &[&str]) -> Vec<String> {
    symbols.iter().map(|symbol| (*symbol).to_owned()).collect()
}

fn unsubscribed_ack(symbols: &[&str]) -> String {
    json!({
        "channel": "subscriptionStatus",
        "status": "unsubscribed",
        "subscription": {"channel": "marketStatsV2", "symbols": symbols},
    })
    .to_string()
}

/// SOL and BTC acked at `start`, both heard from at `start` on the shared
/// stream.
fn both_subscribed(start: Instant) -> StatsCoverage {
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start).silent_after(LIMIT);
    stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    for symbol in ["SOL", "BTC"] {
        assert_eq!(stats.accepts(symbol, SHARED), Accept::Take);
        assert_eq!(stats.on_entry(symbol, SHARED, start), None);
    }
    stats
}

/// BTC's entries stop at `start` while SOL's go on: BTC is silent once the
/// limit has passed, and returned with when.
fn btc_goes_silent(stats: &mut StatsCoverage, start: Instant) -> Instant {
    let at_limit = start + LIMIT;
    stats.on_entry("SOL", SHARED, at_limit);
    assert_eq!(stats.tick(at_limit), (Vec::new(), None), "not over it yet");
    let silent = at_limit + MS;
    stats.on_entry("SOL", SHARED, silent);
    assert_eq!(
        stats.tick(silent),
        (
            vec![Change::Uncovered {
                symbols: owned(&["BTC"]),
                state: StatsState::Silent,
                reason: "no marketStatsV2 entry for 2s while SOL had entries".to_owned(),
                retry_in: backoff(0),
            }],
            None
        )
    );
    silent
}

/// BTC's entries stop while SOL's go on: BTC is uncovered (no row of it,
/// anchors included, is written), asked for again alone after the back-off,
/// and from then on its entries are taken from that stream only.
#[test]
fn a_silent_market_is_uncovered_and_asked_for_alone() {
    let start = Instant::now();
    let mut stats = both_subscribed(start);
    let silent = btc_goes_silent(&mut stats, start);
    assert!(!stats.is_covered("BTC") && stats.is_covered("SOL"));
    assert_eq!(stats.none_covered_for(silent), None, "SOL is recorded");
    let alert = stats.alert(silent + super::stats_coverage::ALERT_EVERY);
    assert!(
        alert.is_some_and(|alert| alert.contains("BTC (silent for")),
        "the warning repeats"
    );

    let due = silent + backoff(0);
    assert_eq!(stats.tick(due - MS), (Vec::new(), None));
    assert_eq!(stats.tick(due), (Vec::new(), Some(owned(&["BTC"]))));
    assert!(
        stats.take_unsubscribes().is_empty(),
        "SOL still takes the shared stream"
    );
    assert_eq!(stats.state("BTC"), Some(StatsState::Pending));
    // BTC from the shared stream is ignored, SOL from it is not.
    assert!(matches!(
        stats.accepts("BTC", SHARED),
        Accept::Ignore(Some(_))
    ));
    assert_eq!(stats.accepts("SOL", SHARED), Accept::Take);
    assert_eq!(stats.accepts("BTC", Some("BTC")), Accept::Take);
    assert_eq!(
        stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due),
        [Change::Covered {
            symbols: owned(&["BTC"]),
            how: "acked"
        }]
    );
    // An ack proves nothing: no row of it, anchors included, until an
    // entry comes.
    assert!(!stats.is_covered("BTC"), "acked, no entry yet");
    assert_eq!(stats.on_entry("BTC", Some("BTC"), due), None);
    assert!(stats.is_covered("BTC"));
    assert!(matches!(
        stats.accepts("BTC", SHARED),
        Accept::Ignore(Some(_))
    ));
}

/// An entry from BTC's old stream before its retry is sent covers it again
/// (chain started anew), and no retry goes out.
#[test]
fn a_silent_market_that_resumes_on_its_own_is_not_asked_for() {
    let start = Instant::now();
    let mut stats = both_subscribed(start);
    let silent = btc_goes_silent(&mut stats, start);
    let back = silent + backoff(0) - MS;
    assert_eq!(stats.accepts("BTC", SHARED), Accept::Take);
    assert_eq!(
        stats.on_entry("BTC", SHARED, back),
        Some(Change::Covered {
            symbols: owned(&["BTC"]),
            how: "its entries arrived without an ack"
        })
    );
    assert_eq!(stats.tick(silent + backoff(0)), (Vec::new(), None));
    assert!(stats.take_unsubscribes().is_empty());
}

/// BTC recovered on its own stream, then that stream goes quiet too: it is
/// asked for alone again, and its own stream is unsubscribed first (a
/// second stream with the same tag could not be told from it). An
/// `unsubscribed` ack is noted, not taken as a refusal.
#[test]
fn a_second_silence_unsubscribes_the_markets_own_stream_first() {
    let start = Instant::now();
    let mut stats = both_subscribed(start);
    let silent = btc_goes_silent(&mut stats, start);
    let due = silent + backoff(0);
    assert_eq!(stats.tick(due).1, Some(owned(&["BTC"])));
    stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due);
    stats.on_entry("BTC", Some("BTC"), due);
    // Its own stream goes quiet; SOL's goes on.
    let quiet = due + LIMIT + MS;
    stats.on_entry("SOL", SHARED, quiet);
    let (changes, retry) = stats.tick(quiet);
    assert!(
        matches!(&changes[..], [Change::Uncovered { state: StatsState::Silent, retry_in, .. }] if *retry_in == backoff(1)),
        "{changes:?}"
    );
    assert_eq!(retry, None);
    let again = quiet + backoff(1);
    stats.on_entry("SOL", SHARED, again);
    assert_eq!(stats.tick(again), (Vec::new(), Some(owned(&["BTC"]))));
    assert_eq!(stats.take_unsubscribes(), [owned(&["BTC"])]);
    assert_eq!(
        stats.on_ack(&ack_of(&unsubscribed_ack(&["BTC"])), again),
        [Change::Noted(
            "a marketStatsV2 unsubscribed ack for BTC".to_owned()
        )]
    );
    assert_eq!(stats.state("BTC"), Some(StatsState::Pending), "not refused");
    assert_eq!(stats.accepts("BTC", Some("BTC")), Accept::Take);
}

/// A silent market is asked for in a subscribe of its own, never with
/// other uncovered markets due at the same time.
#[test]
fn a_silent_market_is_never_asked_for_with_others() {
    let start = Instant::now();
    let all = owned(&["SOL", "BTC", "ETH"]);
    let mut stats = StatsCoverage::sent(&all, start).silent_after(LIMIT);
    stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    assert_eq!(stats.state("ETH"), Some(StatsState::Missing));
    for symbol in ["SOL", "BTC"] {
        stats.on_entry(symbol, SHARED, start);
    }
    let silent = start + LIMIT + MS;
    stats.on_entry("SOL", SHARED, silent);
    // BTC goes silent on the tick that asks for ETH again; ETH is refused.
    assert_eq!(stats.tick(silent).1, Some(owned(&["ETH"])));
    assert!(!stats.is_covered("BTC"));
    stats.on_error(
        &json!({"channel": "error", "subscription": {"channel": "marketStatsV2", "symbols": ["ETH"]}})
            .to_string(),
        silent,
    );
    let both_due = silent + backoff(1);
    stats.on_entry("SOL", SHARED, both_due);
    assert_eq!(stats.tick(both_due).1, Some(owned(&["BTC"])), "alone");
    stats.on_ack(&ack_of(&stats_ack(&["BTC"])), both_due);
    assert_eq!(stats.tick(both_due).1, Some(owned(&["ETH"])));
}

/// The whole stats stream goes quiet: every market is silent and asked for
/// alone in turn; the shared stream is unsubscribed once no market is left
/// on it. Acks of the retries do not stop the clock that ends the run, only
/// an entry does.
#[test]
fn every_market_silent_is_asked_for_alone_and_only_entries_stop_the_clock() {
    let start = Instant::now();
    let mut stats = both_subscribed(start);
    let silent = start + LIMIT + MS;
    assert_eq!(
        stats.tick(silent),
        (
            vec![Change::Uncovered {
                symbols: owned(&["SOL", "BTC"]),
                state: StatsState::Silent,
                reason: "no marketStatsV2 entry for 2s, nor for any other market".to_owned(),
                retry_in: backoff(0),
            }],
            None
        )
    );
    assert_eq!(stats.none_covered_for(silent), Some(Duration::ZERO));
    let due = silent + backoff(0);
    assert_eq!(stats.tick(due).1, Some(owned(&["SOL"])));
    assert!(stats.take_unsubscribes().is_empty(), "BTC is still on it");
    stats.on_ack(&ack_of(&stats_ack(&["SOL"])), due);
    assert!(!stats.is_covered("SOL"), "acked, no entry yet");
    assert_eq!(stats.tick(due).1, Some(owned(&["BTC"])));
    assert_eq!(stats.take_unsubscribes(), [owned(&["BTC", "SOL"])]);
    stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due);
    let later = due + Duration::from_secs(1);
    assert_eq!(
        stats.none_covered_for(later),
        Some(later - silent),
        "acks prove nothing"
    );
    assert_eq!(stats.on_entry("SOL", Some("SOL"), later), None);
    assert_eq!(stats.none_covered_for(later), None);
}

/// The exit report tells each silence: how many, the retries, the last
/// recovery, the entries ignored from another stream and the untagged ones
/// taken.
#[test]
fn the_exit_report_tells_each_silence() {
    let start = Instant::now();
    let mut stats = both_subscribed(start);
    let silent = btc_goes_silent(&mut stats, start);
    let due = silent + backoff(0);
    stats.tick(due);
    stats.on_ack(&ack_of(&stats_ack(&["BTC"])), due);
    for _ in 0..3 {
        assert!(matches!(stats.accepts("BTC", SHARED), Accept::Ignore(_)));
    }
    assert_eq!(stats.accepts("BTC", None), Accept::Take);
    stats.on_entry("BTC", None, due + MS);
    stats.on_entry("BTC", Some("BTC"), due + MS * 2);
    assert_eq!(stats.silences(), 1);
    assert_eq!(
        stats.report(due + Duration::from_secs(5)),
        [format!(
            "PHOENIX funding: BTC: marketStatsV2 went silent 1 times (no entry for over 2s) and was asked for alone after; 1 retries, 1 recoveries, the last {}s into the run; {}s uncovered in all; 3 of its entries from another stream ignored, 1 untagged ones taken; recorded at exit",
            (due + MS - start).as_secs(),
            // From its last entry to its first one back.
            (due + MS - start).as_secs(),
        )]
    );
    // Silent again, and not back by the exit.
    let quiet = due + LIMIT + MS * 3;
    stats.on_entry("SOL", SHARED, quiet);
    stats.tick(quiet);
    let exit = quiet + Duration::from_secs(4);
    let report = stats.report(exit);
    let total = (due + MS - start) + (exit - (due + MS * 2));
    assert!(
        report[0].contains("went silent 2 times")
            && report[0].ends_with(&format!(
                "{}s uncovered in all; 3 of its entries from another stream ignored, 1 untagged ones taken; not recorded at exit (silent: no marketStatsV2 entry for 2s while SOL had entries)",
                total.as_secs()
            )),
        "{report:?}"
    );
}

/// A frame's tag is read as a set; one of another shape is no tag, and
/// the frame is still read.
#[test]
fn a_frames_tag_is_a_set_and_a_bad_one_is_no_tag() {
    let frame = |symbols: &str| {
        format!(
            r#"{{"channel":"marketStatsV2","symbols":{symbols},"slot":1,"slotIndex":0,"stats":[]}}"#
        )
    };
    let tag = |text: &str| {
        let stats = parse_stats(text).unwrap();
        stats.symbols.and_then(stream_tag)
    };
    assert_eq!(tag(&frame(r#"["SOL","BTC"]"#)), Some("BTC,SOL".to_owned()));
    assert_eq!(tag(&frame(r#"["BTC"]"#)), Some("BTC".to_owned()));
    for bad in ["5", r#""BTC""#, r#"[1,2]"#, "null", r#"{"a":1}"#] {
        assert_eq!(tag(&frame(bad)), None, "{bad}");
    }
    let untagged = r#"{"channel":"marketStatsV2","slot":1,"slotIndex":0,"stats":[]}"#;
    assert_eq!(tag(untagged), None);
}

const NS: i64 = 1_000_000_000;
const EIGHT: i64 = 1_797_580_800;
const NINE: i64 = EIGHT + 3_600;

/// A market silent across 09:00, as the recorder handles it with the
/// default two-minute limit: its 09:00 anchor, fetched while it was silent,
/// is not written, and its funding comes back after a seed that starts a
/// new chain. The reader takes nothing from the silent span: the +56 is a
/// gap's total and 09:00 is unknown, never observed.
#[test]
fn a_silent_span_reads_as_a_gap_and_its_hour_unknown() {
    let start = Instant::now();
    let origin = (NINE - 150) * NS;
    let mut stats = StatsCoverage::sent(&owned(&["SOL", "BTC"]), start);
    stats.on_ack(&ack_of(&stats_ack(&["BTC", "SOL"])), start);
    let mut tracker = FundingTracker::new("BTC", units("BTC"));
    let mut rows: Vec<FundingRow> = Vec::new();
    let mut slot = 400_000_000;
    let at = |second: i64| {
        (
            start + Duration::from_secs(second as u64),
            origin + second * NS,
        )
    };
    let mut entry = |stats: &mut StatsCoverage,
                     tracker: &mut FundingTracker,
                     rows: &mut Vec<FundingRow>,
                     tag: Option<&str>,
                     second: i64,
                     counter: i64| {
        let (now, received_ns) = at(second);
        if stats.accepts("BTC", tag) != Accept::Take {
            return;
        }
        if let Some(Change::Covered { .. }) = stats.on_entry("BTC", tag, now) {
            tracker.break_chain();
        }
        slot += 1;
        let entry = StatsEntry {
            counter,
            venue_ns: received_ns / NS * NS,
            slot: Some(slot),
            slot_index: Some(0),
            mark_price: Some("44698.0".to_owned()),
            mark_price_slot: Some(slot - 1),
            oracle_price: None,
        };
        let segment = received_ns - received_ns.rem_euclid(900 * NS);
        rows.extend(tracker.on_stats(&entry, received_ns, segment).unwrap());
    };
    let anchor = |stats: &StatsCoverage,
                  tracker: &mut FundingTracker,
                  rows: &mut Vec<FundingRow>,
                  second: i64,
                  interval: i64,
                  counter: i64| {
        if !stats.is_covered("BTC") {
            return;
        }
        let received_ns = origin + second * NS;
        let anchor = Anchor {
            symbol: "BTC".to_owned(),
            slot: 400_000_000,
            slot_index: 1,
            funding_start_interval: interval,
            counter,
            funding_interval_seconds: Some(3_600),
            funding_period_seconds: Some(28_800),
            max_funding_rate_per_interval: Some(1_305),
        };
        let segment = received_ns - received_ns.rem_euclid(900 * NS);
        rows.extend(tracker.on_anchor(anchor, received_ns, segment));
    };
    anchor(&stats, &mut tracker, &mut rows, 0, EIGHT, 93_645);
    for second in 0..30 {
        entry(&mut stats, &mut tracker, &mut rows, SHARED, second, 93_645);
        stats.on_entry("SOL", SHARED, at(second).0);
        stats.tick(at(second).0);
    }
    // BTC's entries stop at 08:58:00; SOL's go on. A tick every second.
    let mut retried_at = None;
    for second in 30..240 {
        let now = at(second).0;
        stats.on_entry("SOL", SHARED, now);
        if stats.tick(now).1.is_some() {
            retried_at = Some(second);
            stats.on_ack(&ack_of(&stats_ack(&["BTC"])), now);
        }
        if retried_at.is_some() {
            entry(
                &mut stats,
                &mut tracker,
                &mut rows,
                Some("BTC"),
                second,
                93_701,
            );
            // The shared stream resuming with BTC's old counter: ignored.
            entry(&mut stats, &mut tracker, &mut rows, SHARED, second, 93_645);
        }
        if second == 150 {
            // 09:00:00, BTC just gone silent: the 09:00 anchor is not
            // written.
            assert_eq!(stats.state("BTC"), Some(StatsState::Silent));
            anchor(&stats, &mut tracker, &mut rows, second, NINE, 93_701);
        }
    }
    // Silent past 120 s at 09:00:00, asked for again on the next tick (the
    // back-off is half a second in tests).
    assert_eq!(retried_at, Some(29 + 121 + 1));
    anchor(&stats, &mut tracker, &mut rows, 240, NINE, 93_701);
    let kinds: Vec<(RowKind, i64, Option<bool>)> = rows
        .iter()
        .map(|row| (row.kind, row.counter, row.chain_continues))
        .collect();
    assert_eq!(
        kinds,
        [
            (RowKind::IntervalAnchor, 93_645, None),
            (RowKind::SegmentSeed, 93_645, Some(false)),
            (RowKind::SegmentSeed, 93_701, Some(false)),
            (RowKind::IntervalAnchor, 93_701, None),
        ],
        "{rows:#?}"
    );
    let read = read_hours(&rows);
    assert_eq!(
        read.intervals.into_iter().collect::<Vec<_>>(),
        [(EIGHT, Interval::Unknown), (NINE, Interval::Unknown)]
    );
    assert_eq!(
        read.gaps,
        [Gap {
            from: 93_645,
            to: 93_701,
            total: 56,
            intervals: vec![NINE],
        }]
    );
    assert!(read.unnamed.is_empty());
}

// ---------------------------------------------------------------------------
// On the socket
// ---------------------------------------------------------------------------

/// The 09:00 capture's stats frame `index` (its last one, at later slots,
/// past its end) holding the entries of `entries`, tagged `tag`, BTC's
/// counter set to `btc` if given.
fn stats_frame(index: u64, entries: &[&str], tag: &[&str], btc: Option<i64>) -> String {
    let frames = stats_frames();
    let source = &frames[(index as usize).min(frames.len() - 1)].1;
    let mut frame: JsonValue = serde_json::from_str(source).unwrap();
    if index as usize >= frames.len() {
        frame["slot"] = json!(482_946_600 + index);
    }
    frame["symbols"] = json!(tag);
    let stats = frame["stats"].as_array_mut().unwrap();
    stats.retain(|entry| entries.contains(&entry["symbol"].as_str().unwrap()));
    for entry in stats {
        if entry["symbol"] == "BTC"
            && let Some(counter) = btc
        {
            entry["cumulativeFundingQuoteLotsPerBaseLot"] = json!(counter.to_string());
        }
    }
    frame.to_string()
}

/// Frames for one beat of a `Serve` step: both books at the next slot,
/// then the stats frames `stats` gives for the next stats index.
fn beat(
    books: &Arc<AtomicU64>,
    index: &Arc<AtomicU64>,
    stats: impl Fn(u64) -> Vec<String> + Send + 'static,
) -> Box<dyn FnMut(u64) -> Vec<String> + Send> {
    let (books, index) = (Arc::clone(books), Arc::clone(index));
    Box::new(move |_| {
        let slot = books.fetch_add(1, Ordering::SeqCst) + 1;
        let mut frames = vec![
            book_frame("SOL", slot, 0, "[[55.71,1.0]]", "[]"),
            book_frame("BTC", slot, 0, "[[44698.0,0.001]]", "[]"),
        ];
        frames.extend(stats(index.fetch_add(1, Ordering::SeqCst)));
        frames
    })
}

fn serve(
    log: &ClientLog,
    within: Duration,
    frames: Box<dyn FnMut(u64) -> Vec<String> + Send>,
    until_asked: bool,
) -> Step {
    Step::Serve {
        log: log.clone(),
        within,
        every: Duration::from_millis(200),
        frames,
        until_asked,
    }
}

fn funding(root: &Path, market_dir: &str) -> Vec<FundingRow> {
    funding_segments(root, market_dir)
        .iter()
        .flat_map(|path| rows(path))
        .map(|row| row_from_avro(&row))
        .filter(|row| row.kind != RowKind::IntervalAnchor)
        .collect()
}

fn subscribe(symbols: &[&str]) -> JsonValue {
    json!({"type":"subscribe","subscription":{"channel":"marketStatsV2","symbols":symbols}})
}

/// SOL and BTC on one stream; BTC's entries stop while SOL's go on (1 s
/// limit). The recorder asks for BTC alone, and nothing else; BTC's first
/// row from its own stream is a seed starting a new chain, so the counter
/// change across the silence is a gap, not a step. The shared stream then
/// resumes with BTC's old counter: those entries are ignored. SOL's funding
/// and both books go on throughout.
#[test]
fn a_silent_market_is_recovered_on_its_own_stream() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sent: ClientLog = ClientLog::default();
    let (books, index) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let mut steps = sends(acks(&["SOL", "BTC"]));
    // Both markets, BTC at 93,645 (stats indexes 0-4).
    steps.push(serve(
        &sent,
        Duration::from_millis(1_000),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], None)]
        }),
        false,
    ));
    // SOL alone on the shared stream until the recorder asks for BTC; SOL
    // steps 54,014 to 54,021 at index 8.
    steps.push(serve(
        &sent,
        Duration::from_secs(6),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL"], &["BTC", "SOL"], None)]
        }),
        true,
    ));
    // BTC (93,701 by now) on its own stream, and the shared stream back
    // with both, BTC's entry at its old counter.
    steps.push(serve(
        &sent,
        Duration::from_secs(2),
        beat(&books, &index, |i| {
            vec![
                stats_frame(i, &["BTC"], &["BTC"], None),
                stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], Some(93_645)),
            ]
        }),
        false,
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_stats_silent_market",
        &["SOL", "BTC"],
        &ws_url,
        &[("PHOENIX_STATS_SILENCE_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(
                *sent.lock().unwrap(),
                [subscribe(&["BTC"])],
                "one retry, for BTC alone"
            );
            let book_frames = books.load(Ordering::SeqCst) as usize;
            assert_eq!(market_rows(root, "SOLUSDCP").len(), book_frames);
            assert_eq!(market_rows(root, "BTCUSDCP").len(), book_frames);
            let sol: Vec<_> = funding(root, "SOLUSDCP")
                .iter()
                .map(|row| (row.kind, row.counter, row.chain_continues, row.step))
                .collect();
            assert_eq!(
                sol,
                [
                    (RowKind::SegmentSeed, 54_014, Some(false), None),
                    (RowKind::CumulativeStep, 54_021, Some(true), Some(7)),
                ],
                "SOL's chain never broke"
            );
            let btc = funding(root, "BTCUSDCP");
            let kinds: Vec<_> = btc
                .iter()
                .map(|row| (row.kind, row.counter, row.chain_continues, row.step))
                .collect();
            assert_eq!(
                kinds,
                [
                    (RowKind::SegmentSeed, 93_645, Some(false), None),
                    (RowKind::SegmentSeed, 93_701, Some(false), None),
                ],
                "{btc:#?}"
            );
            let read = read_hours(&btc);
            assert_eq!(
                read.gaps
                    .iter()
                    .map(|gap| (gap.from, gap.to, gap.total))
                    .collect::<Vec<_>>(),
                [(93_645, 93_701, 56)]
            );
            assert!(read.unnamed.is_empty());
            assert!(
                !read
                    .intervals
                    .values()
                    .any(|interval| matches!(interval, Interval::Observed(_))),
                "{:?}",
                read.intervals
            );
        },
    );
}

/// BTC's own stream is acked but delivers nothing, while the shared stream
/// keeps sending BTC's entries (1 s limit). Those are ignored, so they do
/// not keep BTC from going silent again: it is asked for alone once more,
/// its own stream unsubscribed first, and its funding comes back when that
/// stream sends.
#[test]
fn ignored_entries_do_not_keep_a_silent_market_alive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sent: ClientLog = ClientLog::default();
    let (books, index) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let mut steps = sends(acks(&["SOL", "BTC"]));
    steps.push(serve(
        &sent,
        Duration::from_millis(1_000),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], None)]
        }),
        false,
    ));
    steps.push(serve(
        &sent,
        Duration::from_secs(6),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL"], &["BTC", "SOL"], None)]
        }),
        true,
    ));
    // The shared stream back with BTC at its old counter; BTC's own stream
    // sends nothing.
    steps.push(serve(
        &sent,
        Duration::from_secs(6),
        beat(&books, &index, |i| {
            vec![stats_frame(
                i,
                &["SOL", "BTC"],
                &["BTC", "SOL"],
                Some(93_645),
            )]
        }),
        true,
    ));
    // Now BTC's own stream sends too.
    steps.push(serve(
        &sent,
        Duration::from_millis(1_500),
        beat(&books, &index, |i| {
            vec![
                stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], Some(93_645)),
                stats_frame(i, &["BTC"], &["BTC"], None),
            ]
        }),
        false,
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_stats_ignored_entries",
        &["SOL", "BTC"],
        &ws_url,
        &[("PHOENIX_STATS_SILENCE_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(
                *sent.lock().unwrap(),
                [
                    subscribe(&["BTC"]),
                    json!({"type":"unsubscribe","subscription":{"channel":"marketStatsV2","symbols":["BTC"]}}),
                    subscribe(&["BTC"]),
                ]
            );
            let btc: Vec<_> = funding(root, "BTCUSDCP")
                .iter()
                .map(|row| (row.kind, row.counter, row.chain_continues, row.step))
                .collect();
            assert_eq!(
                btc,
                [
                    (RowKind::SegmentSeed, 93_645, Some(false), None),
                    (RowKind::SegmentSeed, 93_701, Some(false), None),
                ]
            );
        },
    );
}

/// `frame` with BTC's `markPrice` set to `mark`.
fn with_btc_mark(frame: String, mark: f64) -> String {
    let mut frame: JsonValue = serde_json::from_str(&frame).unwrap();
    for entry in frame["stats"].as_array_mut().unwrap() {
        if entry["symbol"] == "BTC" {
            entry["markPrice"] = json!(mark);
        }
    }
    frame.to_string()
}

/// The stream filter is funding's alone. BTC's own stream is acked but
/// delivers nothing while the shared stream carries BTC with a new mark in
/// every frame (1 s limit): those entries write no funding, but each writes
/// its mark row, since nothing else on the socket carries BTC's mark. Once
/// both streams send BTC, each copy at one `(slot, slotIndex)` writes one
/// row: the order rule drops the second.
#[test]
fn an_entry_ignored_for_funding_still_writes_its_mark() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sent: ClientLog = ClientLog::default();
    let (books, index) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let shared_only = Arc::new(AtomicU64::new(0));
    let mut steps = sends(acks(&["SOL", "BTC"]));
    steps.push(serve(
        &sent,
        Duration::from_millis(1_000),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], None)]
        }),
        false,
    ));
    steps.push(serve(
        &sent,
        Duration::from_secs(6),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL"], &["BTC", "SOL"], None)]
        }),
        true,
    ));
    // The shared stream back with BTC at its old counter and a new mark
    // each frame; BTC's own stream sends nothing.
    let counted = Arc::clone(&shared_only);
    steps.push(serve(
        &sent,
        Duration::from_secs(6),
        beat(&books, &index, move |i| {
            counted.fetch_add(1, Ordering::SeqCst);
            let frame = stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], Some(93_645));
            vec![with_btc_mark(frame, 45_000.5 + i as f64)]
        }),
        true,
    ));
    // Both streams carry BTC, the same frame key and mark on each.
    steps.push(serve(
        &sent,
        Duration::from_millis(1_500),
        beat(&books, &index, |i| {
            let mark = 46_000.5 + i as f64;
            vec![
                with_btc_mark(
                    stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], Some(93_645)),
                    mark,
                ),
                with_btc_mark(stats_frame(i, &["BTC"], &["BTC"], None), mark),
            ]
        }),
        false,
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_stats_ignored_entry_mark",
        &["SOL", "BTC"],
        &ws_url,
        &[("PHOENIX_STATS_SILENCE_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let btc: Vec<_> = funding(root, "BTCUSDCP")
                .iter()
                .map(|row| (row.kind, row.counter))
                .collect();
            assert_eq!(
                btc,
                [
                    (RowKind::SegmentSeed, 93_645),
                    (RowKind::SegmentSeed, 93_701),
                ],
                "no funding from the ignored entries"
            );
            let marks = mark_rows(root, "BTCUSDCP");
            let price = |row: &super::mark::MarkRow| row.mark_price.parse::<f64>().unwrap();
            let from_shared = marks
                .iter()
                .filter(|row| (45_000.0..46_000.0).contains(&price(row)))
                .count();
            assert_eq!(
                from_shared as u64,
                shared_only.load(Ordering::SeqCst),
                "every ignored entry's mark: {marks:#?}"
            );
            let from_both = marks.iter().filter(|row| price(row) >= 46_000.0).count();
            assert!(from_both > 0, "{marks:#?}");
            let keys: Vec<_> = marks.iter().map(|row| (row.slot, row.slot_index)).collect();
            assert!(
                keys.windows(2).all(|pair| pair[0] < pair[1]),
                "one row per frame key, in order: {keys:?}"
            );
        },
    );
}

/// The whole stats stream stops while the books go on (1 s limit): both
/// markets are silent and asked for alone, never together, and the shared
/// stream is unsubscribed before the last one moves off it. The fake server
/// acks every request and sends no entry: the acks do not count as funding
/// recorded, so the run ends after the funding retry limit (3 s in tests)
/// for a restart.
#[test]
fn a_whole_stats_stream_gone_quiet_ends_the_run_though_its_retries_are_acked() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sent: ClientLog = ClientLog::default();
    let (books, index) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let mut steps = sends(acks(&["SOL", "BTC"]));
    steps.push(serve(
        &sent,
        Duration::from_millis(1_000),
        beat(&books, &index, |i| {
            vec![stats_frame(i, &["SOL", "BTC"], &["BTC", "SOL"], None)]
        }),
        false,
    ));
    steps.push(serve(
        &sent,
        Duration::from_secs(10),
        beat(&books, &index, |_| Vec::new()),
        false,
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_stats_whole_stream_silent",
        &["SOL", "BTC"],
        &ws_url,
        &[("PHOENIX_STATS_SILENCE_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("funding has covered no market"),
                "{error:#}"
            );
            let sent = sent.lock().unwrap();
            assert_eq!(sent.first(), Some(&subscribe(&["SOL"])), "{sent:?}");
            for request in sent.iter().filter(|request| request["type"] == "subscribe") {
                assert_eq!(
                    request["subscription"]["symbols"].as_array().unwrap().len(),
                    1,
                    "each alone: {sent:?}"
                );
            }
            if let Some(btc) = sent
                .iter()
                .position(|request| *request == subscribe(&["BTC"]))
            {
                assert!(
                    sent[..btc].contains(&json!({"type":"unsubscribe","subscription":{"channel":"marketStatsV2","symbols":["BTC","SOL"]}})),
                    "the shared stream is unsubscribed first: {sent:?}"
                );
            }
            // Funding rows only from before the silence; books throughout.
            for market_dir in ["SOLUSDCP", "BTCUSDCP"] {
                let kinds: Vec<RowKind> = funding(root, market_dir)
                    .iter()
                    .map(|row| row.kind)
                    .collect();
                assert_eq!(kinds, [RowKind::SegmentSeed], "{market_dir}");
                assert!(market_rows(root, market_dir).len() > 10, "{market_dir}");
            }
        },
    );
}
