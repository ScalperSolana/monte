//! A market's book going stale while the socket and the other markets carry
//! on: trades alone, empty `trades` arrays or images that step back leave
//! its depth unavailable once its limit passes, a fresh image restores it,
//! and a thin market quiet for less than its limit is left alone.

use super::tests::{
    Step, acks, assert_live_is_replay, book_frame, market_rows, phoenix_socket, record_field,
    run_phoenix, trade_frame,
};
use crate::recorder_common::now_timestamp_ns;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::capturing_nats;
use apache_avro::types::Value;
use monte_core::InstrumentId;
use std::path::Path;
use tokio::time::Duration;

/// One archived row, as these tests read it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Row {
    /// An image with levels, at its slot.
    Book(i64),
    /// An empty book the recorder made for a stale market: slot 0, no
    /// slot index, its receive time as its venue time.
    Unseeded,
    /// An empty book of a venue image (crossed or a bad level).
    Empty(i64),
    /// One or more trades in a row.
    Trades,
}

fn long(row: &Value, name: &str) -> i64 {
    match record_field(row, name) {
        Value::Long(value) => *value,
        other => panic!("{name}: {other:?}"),
    }
}

/// A market's rows, with trades in a row folded into one, and each row's
/// receive time.
fn read_rows(root: &Path, market_dir: &str) -> (Vec<Row>, Vec<i64>) {
    let mut kinds = Vec::new();
    let mut received = Vec::new();
    for row in market_rows(root, market_dir) {
        received.push(long(&row, "receivedTimestampNs"));
        let kind = match record_field(&row, "payload") {
            Value::Union(0, snapshot) => {
                let empty = [
                    record_field(snapshot, "bids"),
                    record_field(snapshot, "asks"),
                ]
                .iter()
                .all(|side| matches!(side, Value::Array(levels) if levels.is_empty()));
                let slot = long(&row, "slot");
                if !empty {
                    Row::Book(slot)
                } else if slot == 0 {
                    assert_eq!(
                        record_field(&row, "slotIndex"),
                        &Value::Union(0, Box::new(Value::Null))
                    );
                    assert_eq!(
                        long(&row, "timestampNs"),
                        long(&row, "receivedTimestampNs"),
                        "no venue time"
                    );
                    Row::Unseeded
                } else {
                    Row::Empty(slot)
                }
            }
            Value::Union(2, _) => Row::Trades,
            other => panic!("{other:?}"),
        };
        if !(kind == Row::Trades && kinds.last() == Some(&Row::Trades)) {
            kinds.push(kind);
        }
    }
    (kinds, received)
}

/// The packets replay builds for `rows`: one per receive time.
fn packets(received: &[i64]) -> usize {
    let mut distinct = received.to_vec();
    distinct.dedup();
    distinct.len()
}

const SOL_LEVELS: (&str, &str) = ("[[55.71,1.0]]", "[[55.72,1.0]]");
const BTC_LEVELS: (&str, &str) = ("[[44742.0,0.1314]]", "[[44743.0,0.5]]");
const ORCA_LEVELS: (&str, &str) = ("[[0.9871,10.0]]", "[[0.9873,10.0]]");

fn image(symbol: &str, slot: u64, (bids, asks): (&str, &str)) -> String {
    book_frame(symbol, slot, 0, bids, asks)
}

/// What SOL sends between its seed image and its fresh one.
#[derive(Clone, Copy)]
enum Noise {
    Trades,
    EmptyTrades,
    OlderImages,
}

/// SOL seeded at slot 1000, then only `noise` for about four seconds while
/// BTC sends an image every 100 ms, then a fresh SOL image at slot 2000.
/// The recorder runs until the socket closes. Hands the root, SOL's rows and
/// BTC's to `check`, after checking that live is replay for both.
fn sol_goes_stale(
    name: &str,
    noise: Noise,
    vars: &[(&str, Option<&str>)],
    check: impl FnOnce(&Path, (Vec<Row>, Vec<i64>), (Vec<Row>, Vec<i64>)),
) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Wait(Duration::from_millis(200)));
    steps.push(Step::Send(image("SOL", 1_000, SOL_LEVELS)));
    let mut trade_sequence = 10;
    for i in 0..40u64 {
        steps.push(Step::Send(image("BTC", 1_000 + i, BTC_LEVELS)));
        if i % 3 == 0 {
            steps.push(Step::Send(match noise {
                Noise::Trades => {
                    trade_sequence += 1;
                    trade_frame("SOL", trade_sequence, 1_000 + i, "bid", (100, 55_720_000))
                }
                Noise::EmptyTrades => r#"{"channel":"trades","symbol":"SOL","trades":[]}"#.into(),
                Noise::OlderImages => image("SOL", 999 - i, SOL_LEVELS),
            }));
        }
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    steps.push(Step::Send(image("SOL", 2_000, SOL_LEVELS)));
    for i in 0..5 {
        steps.push(Step::Wait(Duration::from_millis(100)));
        steps.push(Step::Send(image("BTC", 2_000 + i, BTC_LEVELS)));
    }
    steps.push(Step::Wait(Duration::from_millis(100)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    let mut all = vec![("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    all.extend_from_slice(vars);
    run_phoenix(
        &runtime,
        name,
        &["SOL", "BTC"],
        &ws_url,
        &all,
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let sol = read_rows(root, "SOLUSDCP");
            let btc = read_rows(root, "BTCUSDCP");
            std::thread::sleep(Duration::from_millis(300));
            assert_live_is_replay(
                root,
                &payloads,
                (before_ns, after_ns),
                &[
                    ("PHOENIX.SOLUSDCP", packets(&sol.1)),
                    ("PHOENIX.BTCUSDCP", packets(&btc.1)),
                ],
            );
            check(root, sol, btc);
        },
    );
}

/// BTC kept its depth throughout: 45 images, none empty.
fn assert_btc_usable(btc: &[Row]) {
    assert_eq!(btc.len(), 45, "{btc:?}");
    assert!(btc.iter().all(|row| matches!(row, Row::Book(_))), "{btc:?}");
}

/// A replay that starts inside SOL's stale spell starts from the empty
/// book, and one that starts before it from the seed image.
fn assert_replay_starts_unseeded(root: &Path, unseeded_ns: u64) {
    let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
    let sol = InstrumentId::from("PHOENIX.SOLUSDCP");
    let end = unseeded_ns + 60_000_000_000;
    let inside = reader.load_packets(&sol, unseeded_ns + 1, end).unwrap();
    let first = inside[0].updates()[0].as_book_snapshot().unwrap();
    assert!(first.bids.is_empty() && first.asks.is_empty(), "{first:?}");
    assert_eq!(inside[0].timestamp(), unseeded_ns);
    let before = reader.load_packets(&sol, unseeded_ns - 1, end).unwrap();
    let first = before[0].updates()[0].as_book_snapshot().unwrap();
    assert!(!first.bids.is_empty(), "{first:?}");
}

/// The receive time of `market`'s only recorder-made empty book, and of the
/// row before it.
fn stale_spell(root: &Path, market_dir: &str) -> (i64, i64) {
    let rows = market_rows(root, market_dir);
    let at = rows
        .iter()
        .position(|row| {
            matches!(record_field(row, "payload"), Value::Union(0, snapshot)
                if matches!(record_field(snapshot, "bids"), Value::Array(levels) if levels.is_empty()))
                && long(row, "slot") == 0
        })
        .expect("an empty book the recorder made");
    let seed = rows[..at]
        .iter()
        .rposition(|row| matches!(record_field(row, "payload"), Value::Union(0, _)))
        .expect("an image before it");
    (
        long(&rows[seed], "receivedTimestampNs"),
        long(&rows[at], "receivedTimestampNs"),
    )
}

/// Seeded SOL followed only by trades: the first trade with no image after
/// it unseeds SOL once the trade limit (1 s here, 10 s by default) passes,
/// well inside the age limit; BTC keeps its depth, and a fresh image seeds
/// SOL again. Trades go on being recorded meanwhile.
#[test]
fn trades_alone_leave_sol_depth_unavailable_until_a_fresh_image() {
    sol_goes_stale(
        "phoenix_stale_trades",
        Noise::Trades,
        &[
            ("PHOENIX_BOOK_MAX_AGE_SECONDS", Some("SOL=3")),
            ("PHOENIX_BOOK_AFTER_TRADE_SECONDS", Some("SOL=1")),
        ],
        |root, sol, btc| {
            assert_eq!(
                sol.0,
                [
                    Row::Book(1_000),
                    Row::Trades,
                    Row::Unseeded,
                    Row::Trades,
                    Row::Book(2_000)
                ]
            );
            assert_btc_usable(&btc.0);
            let (seed, unseeded) = stale_spell(root, "SOLUSDCP");
            let first_trade = sol.1[1];
            assert!(
                unseeded - first_trade >= 1_000_000_000,
                "after the trade limit"
            );
            assert!(unseeded - seed < 3_000_000_000, "before the age limit");
            assert_replay_starts_unseeded(root, unseeded as u64);
        },
    );
}

/// Seeded SOL followed only by empty `trades` arrays: they refresh
/// nothing, so SOL is unseeded at its age limit (2 s here), BTC keeps its
/// depth, and a fresh image seeds SOL again.
#[test]
fn empty_trade_arrays_leave_sol_depth_unavailable_until_a_fresh_image() {
    sol_goes_stale(
        "phoenix_stale_empty_trades",
        Noise::EmptyTrades,
        &[("PHOENIX_BOOK_MAX_AGE_SECONDS", Some("SOL=2"))],
        |root, sol, btc| {
            assert_eq!(sol.0, [Row::Book(1_000), Row::Unseeded, Row::Book(2_000)]);
            assert_btc_usable(&btc.0);
            let (seed, unseeded) = stale_spell(root, "SOLUSDCP");
            assert!(unseeded - seed > 2_000_000_000, "past the age limit");
            assert_replay_starts_unseeded(root, unseeded as u64);
        },
    );
}

/// Seeded SOL followed only by images that step back in slot: each is
/// dropped and refreshes nothing, so SOL is unseeded at its age limit, BTC
/// keeps its depth, and a fresh image seeds SOL again.
#[test]
fn regressing_images_leave_sol_depth_unavailable_until_a_fresh_image() {
    sol_goes_stale(
        "phoenix_stale_regressing",
        Noise::OlderImages,
        &[("PHOENIX_BOOK_MAX_AGE_SECONDS", Some("SOL=2"))],
        |root, sol, btc| {
            assert_eq!(sol.0, [Row::Book(1_000), Row::Unseeded, Row::Book(2_000)]);
            assert_btc_usable(&btc.0);
            let (seed, unseeded) = stale_spell(root, "SOLUSDCP");
            assert!(unseeded - seed > 2_000_000_000, "past the age limit");
            assert_replay_starts_unseeded(root, unseeded as u64);
        },
    );
}

/// ORCA's longest measured quiet spell, 49.4 s, against its 120 s default,
/// scaled to a 3 s limit: ORCA quiet twice for 1.235 s keeps its book,
/// while BTC sends every 100 ms. Every other market's limit is 1 s, so
/// ORCA keeps its book only through its own override. Quiet past its limit it is
/// unseeded, the recorder goes on, and its next image seeds it again.
#[test]
fn a_quiet_orca_book_is_left_alone_under_its_limit() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["ORCA", "BTC"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Wait(Duration::from_millis(200)));
    let mut btc_slot = 1_000;
    let mut quiet = |steps: &mut Vec<Step>, spell: Duration| {
        let until = spell.as_millis() as u64 / 95;
        for _ in 0..until {
            btc_slot += 1;
            steps.push(Step::Send(image("BTC", btc_slot, BTC_LEVELS)));
            steps.push(Step::Wait(Duration::from_millis(95)));
        }
    };
    let gap = Duration::from_millis(1_235);
    steps.push(Step::Send(image("ORCA", 1, ORCA_LEVELS)));
    quiet(&mut steps, gap);
    steps.push(Step::Send(image("ORCA", 2, ORCA_LEVELS)));
    quiet(&mut steps, gap);
    steps.push(Step::Send(image("ORCA", 3, ORCA_LEVELS)));
    quiet(&mut steps, Duration::from_millis(5_500));
    steps.push(Step::Send(image("ORCA", 4, ORCA_LEVELS)));
    quiet(&mut steps, Duration::from_millis(300));
    let ws_url = runtime.block_on(phoenix_socket(&["ORCA", "BTC"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_quiet_orca",
        &["ORCA", "BTC"],
        &ws_url,
        &[
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            ("PHOENIX_BOOK_MAX_AGE_SECONDS", Some("1,ORCA=3,BTC=30")),
        ],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "the recorder ran to the end: {error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let orca = read_rows(root, "ORCAUSDCP");
            assert_eq!(
                orca.0,
                [
                    Row::Book(1),
                    Row::Book(2),
                    Row::Book(3),
                    Row::Unseeded,
                    Row::Book(4)
                ]
            );
            let gaps: Vec<i64> = orca.1.windows(2).map(|pair| pair[1] - pair[0]).collect();
            assert!(gaps[..2].iter().all(|gap| *gap < 3_000_000_000), "{gaps:?}");
            assert!(gaps[2] > 3_000_000_000, "{gaps:?}");
            let btc = read_rows(root, "BTCUSDCP");
            assert!(btc.0.iter().all(|row| matches!(row, Row::Book(_))));
            std::thread::sleep(Duration::from_millis(300));
            assert_live_is_replay(
                root,
                &payloads,
                (before_ns, after_ns),
                &[
                    ("PHOENIX.ORCAUSDCP", packets(&orca.1)),
                    ("PHOENIX.BTCUSDCP", packets(&btc.1)),
                ],
            );
        },
    );
}

/// The socket's data-silence limit (3 s under test) counts only accepted
/// images and valid trades: a market sending nothing but empty `trades`
/// arrays and images that step back ends the run, so its service restarts
/// it. Its frames still keep the socket itself alive.
#[test]
fn ignored_frames_do_not_keep_the_socket_alive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Send(image("SOL", 1_000, SOL_LEVELS)));
    for i in 0..50 {
        steps.push(Step::Send(if i % 2 == 0 {
            r#"{"channel":"trades","symbol":"SOL","trades":[]}"#.into()
        } else {
            image("SOL", 999 - i, SOL_LEVELS)
        }));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_ignored_frames",
        &["SOL"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("sent no book or trade for 3s"),
                "{error:#}"
            );
            assert_eq!(read_rows(root, "SOLUSDCP").0, [Row::Book(1_000)]);
        },
    );
}

/// A limit that names a market not recorded stops the recorder at startup.
#[test]
fn a_limit_for_a_market_not_recorded_is_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], Vec::new(), true));
    run_phoenix(
        &runtime,
        "phoenix_limit_unknown",
        &["SOL"],
        &ws_url,
        &[("PHOENIX_BOOK_AFTER_TRADE_SECONDS", Some("SOL=5,ETH=5"))],
        |_, error| {
            assert!(
                error
                    .to_string()
                    .contains("PHOENIX_BOOK_AFTER_TRADE_SECONDS names ETH, which is not recorded"),
                "{error:#}"
            );
        },
    );
}
