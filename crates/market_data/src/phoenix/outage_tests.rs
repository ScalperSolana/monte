//! Replay across a recorder outage: a hole between two segments of a
//! market. Depth from before the hole must not be current inside it or
//! after it, whether replay starts inside the hole or runs across it, in
//! one window or in chunks; the first image of the next recording seeds
//! the book again.

use super::parse::{WireFrame, normalize_trade, parse_frame};
use super::record::{PhoenixPayload, encode_avro_event};
use super::tests::{
    Step, acks, assert_live_is_replay, book_frame, definition, market_rows, phoenix_socket,
    publisher_sequences, record_field, run_phoenix, trade_frame, units,
};
use crate::avro_files::dated_partition_dir;
use crate::level_events::{Level, LevelPayload};
use crate::recorder_common::now_timestamp_ns;
use crate::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use crate::test_env::capturing_nats;
use apache_avro::types::Value;
use apache_avro::{Codec, Schema, Writer};
use monte_core::InstrumentId;
use monte_engine::{MarketDataEngine, MarketDataPacket};
use monte_signals::SignalRegistry;
use std::path::{Path, PathBuf};
use tokio::time::Duration;

const SCHEMA: &str = include_str!("../../schemas/phoenix_market_event.avsc");

const SECOND: i64 = 1_000_000_000;
/// 2026-12-19 10:00:00 UTC.
const T0: i64 = 1_797_674_400 * SECOND;
/// The first recording stops here, and the next starts four minutes later:
/// inside the 15-minute seed lookback.
const STOP: i64 = T0 + 60 * SECOND;
const RESTART: i64 = T0 + 300 * SECOND;
const END: i64 = T0 + 900 * SECOND;

fn image(bid: f64) -> PhoenixPayload {
    LevelPayload::Snapshot {
        bids: vec![Level {
            price: bid,
            size: 1.0,
        }],
        asks: vec![Level {
            price: 56.5,
            size: 1.0,
        }],
    }
}

fn trade(sequence: u64) -> PhoenixPayload {
    let text = trade_frame("SOL", sequence, 100, "ask", (100, 55_700_000));
    let WireFrame::Trades(wire) = parse_frame(&text).unwrap() else {
        panic!("a trades frame")
    };
    let trade = normalize_trade(&wire.trades[0], units("SOL")).unwrap();
    LevelPayload::Trade {
        side: trade.side,
        price: trade.price,
        size: trade.size,
        trade_id: trade.sequence.to_string(),
        extra: trade.extra,
    }
}

/// Write SOL's segment `<start>_<stop>.avro` under `root`, as the recorder
/// does: its header names the market, and each row is `(received, event)`.
pub(super) fn segment(
    root: &Path,
    start: i64,
    stop: i64,
    rows: Vec<(i64, PhoenixPayload)>,
) -> PathBuf {
    let schema = Schema::parse_str(SCHEMA).unwrap();
    let dir =
        dated_partition_dir(&root.join("market_data/phoenix/events/SOLUSDCP"), start).unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    let mut writer = Writer::with_codec(&schema, Vec::new(), Codec::Null);
    let definition = serde_json::to_string(&definition("SOL")).unwrap();
    for (key, value) in [
        ("exchange", "PHOENIX"),
        ("stream", "events"),
        ("symbol", "SOLUSDCP"),
        ("venue_symbol", "SOL"),
        ("market_definition", definition.as_str()),
    ] {
        writer
            .add_user_metadata(key.to_owned(), value.as_bytes())
            .unwrap();
    }
    for (sequence, (received, payload)) in rows.into_iter().enumerate() {
        // An empty book is one the recorder made: no venue time, slot 0.
        let made = matches!(&payload, LevelPayload::Snapshot { bids, .. } if bids.is_empty());
        let (venue, key) = if made {
            (received, (0, None))
        } else {
            (
                received / SECOND * SECOND - SECOND,
                (1_000 + sequence as u64, Some(0)),
            )
        };
        writer
            .append(encode_avro_event(
                sequence as i64,
                venue,
                received,
                "SOLUSDCP".to_owned(),
                key,
                payload,
            ))
            .unwrap();
    }
    let path = dir.join(format!("{start}_{stop}.avro"));
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();
    path
}

/// A recording rotated at T0 + 30 s that stops at T0 + 60 s, and the next
/// recording from T0 + 300 s: two trades come after the reconnect before its
/// first image, as the old recorder archived them (no empty book of its own).
fn outage_archive(name: &str) -> PathBuf {
    outage_archive_with(name, false)
}

/// [`outage_archive`], with `marked` the next recording's first trade comes
/// after an empty book in its read, as the recorder now writes it.
fn outage_archive_with(name: &str, marked: bool) -> PathBuf {
    let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let at = |seconds: f64| T0 + (seconds * SECOND as f64) as i64;
    segment(
        &root,
        T0,
        T0 + 30 * SECOND,
        vec![(at(1.0), image(55.71)), (at(2.0), trade(10))],
    );
    segment(
        &root,
        T0 + 30 * SECOND,
        STOP,
        vec![(at(40.0), image(55.72))],
    );
    let mut after = Vec::new();
    if marked {
        after.push((at(300.05), empty()));
    }
    after.extend([
        (at(300.05), trade(11)),
        (at(300.08), trade(12)),
        (at(301.0), image(55.80)),
        (at(305.0), trade(13)),
        (at(320.0), image(55.81)),
    ]);
    segment(&root, RESTART, END, after);
    root
}

fn empty() -> PhoenixPayload {
    LevelPayload::Snapshot {
        bids: Vec::new(),
        asks: Vec::new(),
    }
}

fn sol() -> InstrumentId {
    InstrumentId::from("PHOENIX.SOLUSDCP")
}

/// What one packet is: an image's best bid, an empty book, or trades.
#[derive(Debug, PartialEq)]
enum Seen {
    Image(f64),
    Unseeded,
    Trades(usize),
}

fn seen(packets: &[MarketDataPacket]) -> Vec<(i64, Seen)> {
    packets
        .iter()
        .map(|packet| {
            let at = packet.timestamp() as i64 - T0;
            let first = &packet.updates()[0];
            let what = match first.as_book_snapshot() {
                Some(book) if book.bids.is_empty() && book.asks.is_empty() => Seen::Unseeded,
                Some(book) => Seen::Image(book.bids[0].price),
                None => Seen::Trades(packet.updates().len()),
            };
            (at, what)
        })
        .collect()
}

/// Whether SOL's feed is valid after each packet, as a strategy sees it.
fn valid_after_each(packets: &[MarketDataPacket]) -> Vec<bool> {
    let mut engine =
        MarketDataEngine::from_signal_configs(&[], [sol()], &SignalRegistry::with_builtins())
            .unwrap();
    packets
        .iter()
        .map(|packet| {
            engine.on_packet(packet.clone());
            engine.feed_is_valid(&sol())
        })
        .collect()
}

fn whole(root: &Path, start: i64, end: i64) -> Vec<MarketDataPacket> {
    HistoricalMarketDataReader::new(Some(root.join("market_data")))
        .unwrap()
        .load_packets(&sol(), start as u64, end as u64)
        .unwrap()
}

fn chunked(root: &Path, start: i64, end: i64, chunk_ns: i64) -> Vec<MarketDataPacket> {
    let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
    let run = HistoricalReplayRun::new(reader, vec![sol()], start as u64, end as u64).unwrap();
    let mut stream = run.load_continuous_packet_stream(chunk_ns as u64).unwrap();
    let packets: Vec<_> = stream.by_ref().collect();
    stream.take_error().unwrap();
    packets
}

/// Chunk sizes that put a boundary inside the hole (100 s), exactly where
/// the first recording stops (60 s, 20 s) and exactly where the next starts
/// (150 s, 300 s), and a size longer than the hole (450 s).
const CHUNKS: [i64; 6] = [20, 60, 100, 150, 300, 450];

const SECONDS: i64 = SECOND;

/// Replay running across the hole unseeds SOL where the first recording
/// stops, so the trades after the reconnect meet no book, and the first
/// image of the next recording seeds it again. Chunked replay gives the
/// same packets wherever its boundaries fall.
#[test]
fn replay_across_an_outage_unseeds_at_its_start_and_recovers_on_the_next_image() {
    let root = outage_archive("phoenix_outage_across");
    let packets = whole(&root, T0, END);
    assert_eq!(
        seen(&packets),
        [
            (SECONDS, Seen::Image(55.71)),
            (2 * SECONDS, Seen::Trades(1)),
            (40 * SECONDS, Seen::Image(55.72)),
            (60 * SECONDS, Seen::Unseeded),
            (300 * SECONDS + 50_000_000, Seen::Trades(1)),
            (300 * SECONDS + 80_000_000, Seen::Trades(1)),
            (301 * SECONDS, Seen::Image(55.80)),
            (305 * SECONDS, Seen::Trades(1)),
            (320 * SECONDS, Seen::Image(55.81)),
        ]
    );
    assert_eq!(
        valid_after_each(&packets),
        [true, true, true, false, false, false, true, true, true]
    );
    // No venue time on the empty book replay makes.
    assert_eq!(packets[3].updates()[0].header.venue_timestamp_ns, None);
    for chunk in CHUNKS {
        assert_eq!(
            chunked(&root, T0, END, chunk * SECOND),
            packets,
            "{chunk} s chunks"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Replay that starts inside the hole, at its first instant, or at the
/// next recording's first instant takes no seed from before the hole: SOL
/// is unseeded until the next image, though an image from before the hole
/// is inside the 15-minute lookback. Starting just before the hole still
/// seeds from that image, and unseeds where the hole begins.
#[test]
fn replay_started_inside_an_outage_takes_no_seed_from_before_it() {
    let root = outage_archive("phoenix_outage_inside");
    let after_reconnect = [
        (300 * SECONDS + 50_000_000, Seen::Trades(1)),
        (300 * SECONDS + 80_000_000, Seen::Trades(1)),
        (301 * SECONDS, Seen::Image(55.80)),
        (305 * SECONDS, Seen::Trades(1)),
        (320 * SECONDS, Seen::Image(55.81)),
    ];
    for start in [STOP, T0 + 120 * SECOND, RESTART] {
        let mut packets = whole(&root, start, END);
        if start == STOP {
            // The hole's own empty book, at the start: no seed either way.
            assert_eq!(seen(&packets[..1]), [(60 * SECONDS, Seen::Unseeded)]);
            packets.remove(0);
        }
        assert_eq!(seen(&packets), after_reconnect, "start {}", start - T0);
        assert_eq!(valid_after_each(&packets), [false, false, true, true, true]);
        let packets = whole(&root, start, END);
        for chunk in CHUNKS {
            assert_eq!(
                chunked(&root, start, END, chunk * SECOND),
                packets,
                "start {} in {chunk} s chunks",
                start - T0
            );
        }
    }
    let packets = whole(&root, STOP - SECOND, END);
    assert_eq!(
        seen(&packets[..2]),
        [
            (40 * SECONDS, Seen::Image(55.72)),
            (60 * SECONDS, Seen::Unseeded)
        ]
    );
    // Within the first recording, a rotation is no hole.
    let packets = whole(&root, T0 + 35 * SECOND, T0 + 50 * SECOND);
    assert_eq!(
        seen(&packets),
        [
            (SECONDS, Seen::Image(55.71)),
            (2 * SECONDS, Seen::Trades(1)),
            (40 * SECONDS, Seen::Image(55.72))
        ]
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The recorder's own empty book before a new recording's first trade
/// changes nothing for replay across the hole: the hole already unseeded
/// the book, and the read holding the trade is one packet, empty book first.
#[test]
fn a_marked_recording_replays_across_an_outage_alike() {
    let root = outage_archive_with("phoenix_outage_marked", true);
    let packets = whole(&root, T0, END);
    let seen = seen(&packets);
    assert_eq!(seen[3], (60 * SECONDS, Seen::Unseeded));
    assert_eq!(seen[4], (300 * SECONDS + 50_000_000, Seen::Unseeded));
    assert_eq!(
        packets[4].updates().len(),
        2,
        "the empty book and the trade"
    );
    assert!(packets[4].updates()[1].as_trade_update().is_some());
    assert_eq!(
        valid_after_each(&packets),
        [true, true, true, false, false, false, true, true, true]
    );
    for chunk in CHUNKS {
        assert_eq!(chunked(&root, T0, END, chunk * SECOND), packets);
    }
    let inside = whole(&root, T0 + 120 * SECOND, END);
    assert_eq!(inside[..], packets[4..]);
    let _ = std::fs::remove_dir_all(&root);
}

/// A run whose first event for a market is a trade puts an empty book
/// before it, in the same envelope and under the same publisher sequence,
/// so a live consumer holding a book from before the run unseeds it until
/// the market's first image; replay builds the same packets. A market whose
/// first event is an image gets none.
#[test]
fn a_run_that_begins_with_a_trade_unseeds_the_book_first() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Wait(Duration::from_millis(200)));
    for frame in [
        trade_frame("SOL", 11, 1_000, "ask", (100, 55_700_000)),
        book_frame("BTC", 1_000, 0, "[[44742.0,0.1314]]", "[[44743.0,0.5]]"),
        trade_frame("SOL", 12, 1_000, "ask", (100, 55_700_000)),
        book_frame("SOL", 1_001, 0, "[[55.71,1.0]]", "[[55.72,1.0]]"),
        trade_frame("SOL", 13, 1_001, "ask", (100, 55_710_000)),
    ] {
        steps.push(Step::Send(frame));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_trade_first",
        &["SOL", "BTC"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let sol = market_rows(root, "SOLUSDCP");
            let field = |row: &Value, name| record_field(row, name).clone();
            let kinds: Vec<i32> = sol
                .iter()
                .map(|row| match field(row, "payload") {
                    Value::Union(branch, _) => branch as i32,
                    other => panic!("{other:?}"),
                })
                .collect();
            // Snapshot, trade, trade, snapshot, trade.
            assert_eq!(kinds, [0, 2, 2, 0, 2]);
            let Value::Union(0, unseed) = field(&sol[0], "payload") else {
                unreachable!()
            };
            assert_eq!(field(&unseed, "bids"), Value::Array(Vec::new()));
            assert_eq!(field(&sol[0], "slot"), Value::Long(0));
            for name in ["receivedTimestampNs", "sequenceNumber"] {
                assert_eq!(field(&sol[0], name), field(&sol[1], name), "{name}");
            }
            assert_eq!(
                field(&sol[0], "timestampNs"),
                field(&sol[0], "receivedTimestampNs")
            );
            assert_eq!(market_rows(root, "BTCUSDCP").len(), 1);
            std::thread::sleep(Duration::from_millis(300));
            let payloads_now = payloads.lock().unwrap().clone();
            assert_eq!(publisher_sequences(&payloads_now, "SOLUSDCP"), [0, 1, 2, 3]);
            assert_live_is_replay(
                root,
                &payloads,
                (before_ns, after_ns),
                &[("PHOENIX.SOLUSDCP", 4), ("PHOENIX.BTCUSDCP", 1)],
            );
        },
    );
}

/// A writer opens a file only for a row, so a market silent for a whole
/// segment window leaves a hole in its file names, and replay unseeds it
/// there too. Here SOL records nothing through a one-second window (its age
/// limit off) while BTC sends every 100 ms: live keeps SOL's book, replay
/// unseeds it at the hole and the next image seeds it again.
#[test]
fn a_market_silent_for_a_whole_window_replays_unseeded_across_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Wait(Duration::from_millis(200)));
    steps.push(Step::Send(book_frame(
        "SOL",
        1_000,
        0,
        "[[55.71,1.0]]",
        "[[55.72,1.0]]",
    )));
    for slot in 0..26 {
        steps.push(Step::Send(book_frame(
            "BTC",
            1_000 + slot,
            0,
            "[[44742.0,0.1314]]",
            "[[44743.0,0.5]]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    steps.push(Step::Send(book_frame(
        "SOL",
        2_000,
        0,
        "[[55.71,1.0]]",
        "[[55.72,1.0]]",
    )));
    steps.push(Step::Wait(Duration::from_millis(100)));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_quiet_window",
        &["SOL", "BTC"],
        &ws_url,
        &[
            ("SEGMENT_SECONDS", Some("1")),
            ("PHOENIX_BOOK_MAX_AGE_SECONDS", Some("SOL=0")),
        ],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let files = super::tests::market_segments(root, "SOLUSDCP");
            assert_eq!(files.len(), 2, "{files:?}");
            let stop = |path: &PathBuf| {
                let stem = path.file_stem().unwrap().to_str().unwrap().to_owned();
                let (start, stop) = stem.split_once('_').unwrap();
                (start.parse::<i64>().unwrap(), stop.parse::<i64>().unwrap())
            };
            let (first, second) = (stop(&files[0]), stop(&files[1]));
            assert!(first.1 < second.0, "a hole: {first:?} {second:?}");
            let packets = HistoricalMarketDataReader::new(Some(root.join("market_data")))
                .unwrap()
                .load_packets(&sol(), before_ns, after_ns)
                .unwrap();
            let seen: Vec<_> = seen(&packets).into_iter().map(|(_, what)| what).collect();
            assert_eq!(
                seen,
                [Seen::Image(55.71), Seen::Unseeded, Seen::Image(55.71)]
            );
            assert_eq!(packets[1].timestamp() as i64, first.1);
        },
    );
}
