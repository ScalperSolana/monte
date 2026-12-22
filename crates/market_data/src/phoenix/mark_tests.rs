//! The mark stream, `phoenix/mark/`: on Phoenix's captured `marketStatsV2`
//! frames, through the real writer and the whole recorder.

use super::config::MarketConfig;
use super::funding::parse_stats;
use super::funding_tests::{funding_segments, kinds_of, stats_frames};
use super::mark::{MarkRow, MarkTracker, MarkWriter};
use super::parse::{WireFrame, parse_frame};
use super::stats_coverage::backoff;
use super::stream_writer::{FAILING, StreamRow, StreamSpec};
use super::tests::{
    Step, acks, book_frame, definition, market_rows, phoenix_socket, publisher_sequences,
    record_field, rows, run_phoenix, sends, units,
};
use crate::recorder_common::now_timestamp_ns;
use crate::test_env::{capturing_nats, segment_definition, segment_files};
use apache_avro::types::Value;
use apache_avro::{Codec, Reader, Schema};
use monte_venues::phoenix::MarketDefinition;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::time::{Duration, Instant};

/// The `marketStatsV2` ack, then the first 20 `marketStatsV2` frames of a
/// live capture of `wss://perp-api.phoenix.trade/v1/ws` from 09:57:24 UTC
/// on 21 December 2026 (SPCX, GOOGL, GOLD and SOL, US markets closed), each
/// with its local receive time `w`.
const CAPTURE_0958: &str = include_str!("../../../../tests/fixtures/phoenix/mark/stats-0958.jsonl");

const MARK_SCHEMA: &str = include_str!("../../schemas/phoenix_mark.avsc");

fn mark_schema() -> &'static Schema {
    Box::leak(Box::new(Schema::parse_str(MARK_SCHEMA).unwrap()))
}

/// The capture's stats frames, each with its receive time.
fn capture_0958() -> Vec<(i64, String)> {
    CAPTURE_0958
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let line: JsonValue = serde_json::from_str(line).unwrap();
            (
                line["w"].as_i64().unwrap(),
                line["d"].as_str().unwrap().to_owned(),
            )
        })
        .filter(|(_, text)| matches!(parse_frame(text).unwrap(), WireFrame::Stats(_)))
        .collect()
}

/// Every market's rows from `frames`, all in one segment.
fn play(frames: &[(i64, String)]) -> BTreeMap<String, Vec<MarkRow>> {
    let mut trackers: BTreeMap<String, MarkTracker> = BTreeMap::new();
    let mut rows: BTreeMap<String, Vec<MarkRow>> = BTreeMap::new();
    for (received_ns, text) in frames {
        let stats = parse_stats(text).unwrap();
        for entry in &stats.stats {
            let symbol = entry.symbol.to_string();
            let row = trackers
                .entry(symbol.clone())
                .or_default()
                .observe(
                    entry,
                    stats.slot,
                    stats.slot_index,
                    *received_ns,
                    0,
                    units(&symbol),
                )
                .unwrap();
            rows.entry(symbol).or_default().extend(row);
        }
    }
    rows
}

/// The 21 December capture: about one frame a second per market, and the
/// rows the on-change rule gives, with every value as Phoenix sent it
/// (counted from the capture's text by hand, outside the recorder).
#[test]
fn the_captured_frames_write_a_row_per_change_with_the_text_sent() {
    let rows = play(&capture_0958());
    let counts: Vec<(&str, usize)> = rows
        .iter()
        .map(|(symbol, rows)| (symbol.as_str(), rows.len()))
        .collect();
    assert_eq!(
        counts,
        [("GOLD", 17), ("GOOGL", 17), ("SOL", 18), ("SPCX", 17)]
    );
    let schema = Schema::parse_str(MARK_SCHEMA).unwrap();
    assert!(
        rows.values()
            .flatten()
            .all(|row| row.to_avro().validate(&schema))
    );
    assert_eq!(
        rows["SOL"][0],
        MarkRow {
            received_ns: 1_797_847_044_322_000_000,
            venue_ns: 1_797_847_043_000_000_000,
            slot: Some(484_158_890),
            slot_index: Some(196),
            symbol: "SOL".to_owned(),
            mark_price: "58.09".to_owned(),
            mark_price_ticks: Some(5_809),
            mark_price_slot: Some(484_158_890),
            oracle_price: Some("58.09".to_owned()),
            mid_price: Some("58.105000000000004".to_owned()),
            open_interest: Some("185079.41".to_owned()),
        }
    );
    let gold = rows["GOLD"].last().unwrap();
    assert_eq!(
        (
            gold.mark_price.as_str(),
            gold.mark_price_slot,
            gold.oracle_price.as_deref(),
            gold.mid_price.as_deref(),
            gold.open_interest.as_deref()
        ),
        (
            "3652.2",
            Some(484_158_977),
            Some("3651.2"),
            Some("3652.6"),
            Some("14.954")
        )
    );
    assert_eq!(
        rows["GOOGL"].last().unwrap().mid_price.as_deref(),
        Some("293.04999999999995")
    );
}

/// A row read back from `phoenix_mark.avsc`.
fn mark_from_avro(value: &Value) -> MarkRow {
    let field = |name| record_field(value, name).clone();
    let long = |name| match field(name) {
        Value::Long(v) => v,
        other => panic!("{name}: {other:?}"),
    };
    let opt = |name| match field(name) {
        Value::Union(0, _) => None,
        Value::Union(1, inner) => Some(*inner),
        other => panic!("{name}: {other:?}"),
    };
    let opt_long = |name| {
        opt(name).map(|v| match v {
            Value::Long(v) => v,
            other => panic!("{name}: {other:?}"),
        })
    };
    let string = |v: Value| match v {
        Value::String(v) => v,
        other => panic!("{other:?}"),
    };
    MarkRow {
        received_ns: long("receivedTimestampNs"),
        venue_ns: long("venueTimestampNs"),
        slot: opt_long("slot"),
        slot_index: opt("slotIndex").map(|v| match v {
            Value::Int(v) => v,
            other => panic!("slotIndex: {other:?}"),
        }),
        symbol: string(field("symbol")),
        mark_price: string(field("markPrice")),
        mark_price_ticks: opt_long("markPriceTicks"),
        mark_price_slot: opt_long("markPriceSlot"),
        oracle_price: opt("oraclePrice").map(string),
        mid_price: opt("midPrice").map(string),
        open_interest: opt("openInterest").map(string),
    }
}

pub(super) fn mark_segments(root: &Path, market_dir: &str) -> Vec<PathBuf> {
    segment_files(&root.join("market_data/phoenix/mark").join(market_dir))
}

pub(super) fn mark_rows(root: &Path, market_dir: &str) -> Vec<MarkRow> {
    mark_segments(root, market_dir)
        .iter()
        .flat_map(|path| rows(path))
        .map(|row| mark_from_avro(&row))
        .collect()
}

/// A finalized segment's `<start>_<end>.avro`.
fn window(path: &Path) -> (i64, i64) {
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let (start, end) = stem.split_once('_').expect("a finalized segment name");
    (start.parse().unwrap(), end.parse().unwrap())
}

fn settle() {
    std::thread::sleep(std::time::Duration::from_millis(150));
}

fn is_open(path: &Path) -> bool {
    !path.file_stem().unwrap().to_str().unwrap().contains('_')
}

/// Rows readable in a market's open segment.
fn readable(dir: &Path) -> usize {
    segment_files(dir)
        .iter()
        .filter(|path| is_open(path))
        .filter_map(|path| Reader::new(std::fs::File::open(path).ok()?).ok())
        .map(|reader| reader.filter(Result::is_ok).count())
        .sum()
}

fn sol_spec(root: &Path) -> (StreamSpec, PathBuf) {
    let market = MarketConfig::from_definition(&definition("SOL")).unwrap();
    let dir = root.join("mark").join(&market.market_dir);
    let spec = StreamSpec {
        schema: mark_schema(),
        codec: Codec::Null,
        data_dir: root.to_path_buf(),
        market,
        segment_duration: Some(Duration::from_secs(900)),
        stop: Default::default(),
        timed_flush: None,
    };
    (spec, dir)
}

/// Mark rows go through the real writer to `phoenix/mark/SOLUSDCP/` and
/// read back as the same rows. With the timed flush off, the writer thread
/// writes them through at its first rotation check, then not again until a
/// minute has passed, and closing writes the rest.
#[test]
fn mark_rows_round_trip_through_the_writer_and_are_written_through_each_minute() {
    let root = std::env::temp_dir().join(format!("phoenix_mark_writer_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (spec, dir) = sol_spec(&root);
    let sol = play(&capture_0958()).remove("SOL").unwrap();
    // The capture's clock: its rows fall in the 09:45 segment.
    let start_ns = 1_797_847_000_000_000_000;
    let at = |seconds: i64| sol[0].received_ns + seconds * 1_000_000_000;
    let mut writer = MarkWriter::open(spec, start_ns).unwrap();
    writer.hold(sol[..2].to_vec());
    writer.release();
    settle();
    assert_eq!(
        readable(&dir),
        0,
        "nothing is written through before a check"
    );
    writer.close_expired(at(30));
    settle();
    assert_eq!(readable(&dir), 2, "the first check writes the rows through");
    writer.hold(sol[2..].to_vec());
    writer.release();
    writer.close_expired(at(31));
    settle();
    assert_eq!(readable(&dir), 2, "a second later, not yet");
    writer.close_expired(at(90));
    settle();
    assert_eq!(readable(&dir), sol.len(), "a minute after the last");
    assert_eq!(writer.close(), None);
    let segments = segment_files(&dir);
    assert_eq!(segments.len(), 1, "{segments:?}");
    assert!(!is_open(&segments[0]));
    let back: Vec<MarkRow> = rows(&segments[0]).iter().map(mark_from_avro).collect();
    assert_eq!(back, sol);
    assert_eq!(
        segment_definition::<MarketDefinition>(&segments[0]),
        definition("SOL")
    );
    let header = Reader::new(std::fs::File::open(&segments[0]).unwrap())
        .unwrap()
        .user_metadata()
        .clone();
    assert_eq!(header["stream"], b"mark");
    let _ = std::fs::remove_dir_all(&root);
}

/// With a timed flush, the writer thread writes mark rows through at its
/// first rotation check, then again once the interval has passed since,
/// as the book's rows are: a killed recorder loses about that long of
/// marks, not a minute.
#[test]
fn mark_rows_are_written_through_on_the_timed_flush_interval() {
    let root = std::env::temp_dir().join(format!("phoenix_mark_timed_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (mut spec, dir) = sol_spec(&root);
    spec.timed_flush = Some(Duration::from_secs(15));
    let sol = play(&capture_0958()).remove("SOL").unwrap();
    let start_ns = 1_797_847_000_000_000_000;
    let at = |seconds: i64| sol[0].received_ns + seconds * 1_000_000_000;
    let mut writer = MarkWriter::open(spec, start_ns).unwrap();
    writer.hold(sol[..2].to_vec());
    writer.release();
    writer.close_expired(at(30));
    settle();
    assert_eq!(readable(&dir), 2, "the first check writes the rows through");
    writer.hold(sol[2..].to_vec());
    writer.release();
    writer.close_expired(at(44));
    settle();
    assert_eq!(readable(&dir), 2, "14 s later, not yet");
    writer.close_expired(at(45));
    settle();
    assert_eq!(readable(&dir), sol.len(), "15 s after the last");
    assert_eq!(writer.close(), None);
    let _ = std::fs::remove_dir_all(&root);
}

/// The recorder writes a market's mark rows through on
/// `PHOENIX_EVENTS_FLUSH_SECONDS`, as its book rows: rows a second old are
/// in the open file under a 1 s interval, long before a minute.
#[test]
fn the_recorder_writes_mark_rows_through_on_the_flush_interval() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let name = "phoenix_mark_flush_interval";
    let dir = std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("market_data/phoenix/mark/SOLUSDCP");
    let frames: Vec<String> = stats_frames().into_iter().map(|(_, text)| text).collect();
    let (first, later) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    // Books every half second keep the socket's data alive while it waits.
    let mut slot = 1;
    let mut wait = |steps: &mut Vec<Step>, halves: u32| {
        for _ in 0..halves {
            slot += 1;
            steps.push(Step::Send(book_frame(
                "SOL",
                slot,
                0,
                "[[55.71,1.0]]",
                "[]",
            )));
            steps.push(Step::Wait(Duration::from_millis(500)));
        }
    };
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Send(frames[0].clone()));
    wait(&mut steps, 3);
    let (seen, at) = (Arc::clone(&first), dir.clone());
    steps.push(Step::Do(Box::new(move || {
        seen.store(readable(&at), Ordering::Release)
    })));
    steps.extend(frames[1..].iter().cloned().map(Step::Send));
    wait(&mut steps, 5);
    let (seen, at) = (Arc::clone(&later), dir.clone());
    steps.push(Step::Do(Box::new(move || {
        seen.store(readable(&at), Ordering::Release)
    })));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix(
        &runtime,
        name,
        &["SOL"],
        &ws_url,
        &[("PHOENIX_EVENTS_FLUSH_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let all = mark_rows(root, "SOLUSDCP").len();
            let (first, later) = (first.load(Ordering::Acquire), later.load(Ordering::Acquire));
            assert!(
                first >= 1 && first < all,
                "the first frame's row is written through at the first check: {first} of {all}"
            );
            assert_eq!(
                later, all,
                "the later rows a second after their flush was due"
            );
        },
    );
}

/// A mark writer that fails degrades the market's mark alone, as a funding
/// writer does: rows are dropped, a new writer is opened after the
/// back-off, and the first row it writes through ends it.
#[test]
fn a_failed_mark_writer_is_degraded_until_a_new_one_writes() {
    let root = std::env::temp_dir().join(format!("phoenix_mark_failed_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (spec, dir) = sol_spec(&root);
    let row = play(&capture_0958()).remove("SOL").unwrap().remove(0);
    let now_ns = || now_timestamp_ns().unwrap();
    let at_now = |row: &MarkRow| MarkRow {
        received_ns: now_ns(),
        ..row.clone()
    };
    let mut writer = MarkWriter::open(spec, now_ns()).unwrap();
    FAILING.lock().unwrap().push(dir.clone());
    writer.hold([at_now(&row)]);
    writer.release();
    settle();
    writer.close_expired(now_ns());
    let failed = Instant::now();
    assert!(writer.degraded());
    let report = writer.report().unwrap();
    assert!(
        report.starts_with(
            "PHOENIX SOL: mark writer failed 1 times, still degraded at exit; mark not recorded from 20"
        ),
        "{report}"
    );
    FAILING.lock().unwrap().retain(|failing| *failing != dir);
    let checked = writer.check(failed + backoff(0), now_ns());
    assert!(checked.reopened);
    assert!(
        checked.log[0].contains("opened a new mark writer (try 1)"),
        "{:?}",
        checked.log
    );
    assert!(writer.degraded(), "a reopen is not a write");
    writer.hold([at_now(&row)]);
    writer.release();
    settle();
    writer.close_expired(now_ns());
    settle();
    let checked = writer.check(Instant::now(), now_ns());
    assert!(
        checked.log[0].contains("mark writes resumed after"),
        "{:?}",
        checked.log
    );
    assert!(!writer.degraded());
    assert_eq!(writer.close(), None);
    assert_eq!(
        segment_files(&dir)
            .iter()
            .flat_map(|path| rows(path))
            .count(),
        1,
        "only the new writer's row"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// `frame` with `symbol`'s funding counter taken out of its text, the rest
/// as sent.
fn without_counter(frame: &str, symbol: &str) -> String {
    let at = frame
        .find(&format!(r#","symbol":"{symbol}""#))
        .expect("the counter comes just before the symbol");
    let open = frame[..at].rfind('{').unwrap();
    let field = &frame[open + 1..=at];
    assert!(
        field.starts_with(r#""cumulativeFundingQuoteLotsPerBaseLot":"#),
        "{field}"
    );
    format!("{}{}", &frame[..=open], &frame[at + 1..])
}

/// The 09:00 capture's stats frames, after a SOL book and the acks, with
/// time for the writers between them.
fn stats_steps(frames: &[String]) -> Vec<Step> {
    let mut steps = sends(acks(&["SOL", "BTC", "ETH"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    for frame in frames {
        steps.push(Step::Send(frame.clone()));
        steps.push(Step::Wait(Duration::from_millis(50)));
    }
    steps.push(Step::Send(book_frame("SOL", 2, 0, "[[55.72,1.0]]", "[]")));
    steps.push(Step::Wait(Duration::from_millis(200)));
    steps
}

/// The 09:00 capture's eleven stats frames write each market's mark rows to
/// `phoenix/mark/`, with the definition in the header and the text Phoenix
/// sent, beside its funding rows. Stats frames take no publisher sequence:
/// only the books reach the live stream. SOL's first entry has no funding
/// counter: its funding is skipped and its mark is still written.
#[test]
fn stats_entries_write_mark_rows_beside_funding_and_never_reach_the_live_stream() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut frames: Vec<String> = stats_frames().into_iter().map(|(_, text)| text).collect();
    assert_eq!(frames.len(), 11);
    let slot_of = |frame: &str| i64::try_from(parse_stats(frame).unwrap().slot.unwrap().0).unwrap();
    let (first_slot, second_slot) = (slot_of(&frames[0]), slot_of(&frames[1]));
    frames[0] = without_counter(&frames[0], "SOL");
    let ws_url = runtime.block_on(phoenix_socket(
        &["SOL", "BTC", "ETH"],
        stats_steps(&frames),
        true,
    ));
    let (nats_url, payloads) = capturing_nats();
    run_phoenix(
        &runtime,
        "phoenix_mark_rows",
        &["SOL", "BTC", "ETH"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            // Counted from the capture's text by hand: a row per change of
            // mark, mark slot or oracle.
            for (market, count) in [("SOLUSDCP", 6), ("BTCUSDCP", 8), ("ETHUSDCP", 6)] {
                let segments = mark_segments(root, market);
                assert_eq!(segments.len(), 1, "{market}: {segments:?}");
                assert!(!is_open(&segments[0]), "{market}");
                assert_eq!(mark_rows(root, market).len(), count, "{market}");
                let symbol = market.trim_end_matches("USDCP");
                assert_eq!(
                    segment_definition::<MarketDefinition>(&segments[0]),
                    definition(symbol)
                );
            }
            let sol = mark_rows(root, "SOLUSDCP");
            let first = &sol[0];
            assert_eq!(first.slot, Some(first_slot));
            assert_eq!(
                (
                    first.slot_index,
                    first.venue_ns,
                    first.mark_price.as_str(),
                    first.mark_price_ticks,
                    first.mark_price_slot,
                    first.oracle_price.as_deref(),
                    first.mid_price.as_deref(),
                    first.open_interest.as_deref()
                ),
                (
                    Some(207),
                    1_797_584_393_000_000_000,
                    "55.39",
                    Some(5_539),
                    Some(482_946_490),
                    Some("55.38"),
                    Some("55.405"),
                    Some("185612.28")
                )
            );
            assert!(
                sol.windows(2)
                    .all(|pair| pair[0].received_ns <= pair[1].received_ns)
            );
            // SOL's funding starts at its second frame; BTC's and ETH's at
            // their first, with the 09:00 step.
            let funding = rows(&funding_segments(root, "SOLUSDCP")[0]);
            assert_eq!(
                record_field(&funding[0], "slot"),
                &Value::Union(1, Box::new(Value::Long(second_slot))),
                "SOL's first entry has no counter"
            );
            for market in ["BTCUSDCP", "ETHUSDCP"] {
                assert_eq!(
                    kinds_of(&funding_segments(root, market)),
                    ["SegmentSeed", "CumulativeStep"],
                    "{market}"
                );
            }
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 2);
            std::thread::sleep(Duration::from_millis(300));
            let payloads = payloads.lock().unwrap();
            assert_eq!(publisher_sequences(&payloads, "SOLUSDCP"), [0, 1]);
            assert!(publisher_sequences(&payloads, "BTCUSDCP").is_empty());
            assert!(publisher_sequences(&payloads, "ETHUSDCP").is_empty());
        },
    );
}

/// SOL's funding writer and BTC's mark writer fail throughout the run:
/// SOL's mark and BTC's funding, and every other stream, are written as if
/// nothing had happened, and the books go on.
#[test]
fn a_failed_side_stream_leaves_the_other_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let name = "phoenix_mark_one_fails";
    let base = std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("market_data/phoenix");
    let failing = [base.join("funding/SOLUSDCP"), base.join("mark/BTCUSDCP")];
    FAILING.lock().unwrap().extend(failing.clone());
    let frames: Vec<String> = stats_frames().into_iter().map(|(_, text)| text).collect();
    let ws_url = runtime.block_on(phoenix_socket(
        &["SOL", "BTC", "ETH"],
        stats_steps(&frames),
        true,
    ));
    run_phoenix(
        &runtime,
        name,
        &["SOL", "BTC", "ETH"],
        &ws_url,
        &[],
        |root, error| {
            FAILING
                .lock()
                .unwrap()
                .retain(|path| !failing.contains(path));
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(mark_rows(root, "SOLUSDCP").len(), 6);
            assert_eq!(mark_rows(root, "ETHUSDCP").len(), 6);
            assert!(mark_rows(root, "BTCUSDCP").is_empty());
            assert!(
                funding_segments(root, "SOLUSDCP")
                    .iter()
                    .all(|path| rows(path).is_empty())
            );
            for market in ["BTCUSDCP", "ETHUSDCP"] {
                assert_eq!(
                    kinds_of(&funding_segments(root, market)),
                    ["SegmentSeed", "CumulativeStep"],
                    "{market}"
                );
            }
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 2);
        },
    );
}

/// On one-second segments, every mark file is finalized, no two overlap,
/// and each opens with a row; read in order they hold every change the
/// frames made, and funding rotates beside them.
#[test]
fn mark_files_rotate_with_the_segments_and_each_opens_with_a_row() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames: Vec<String> = stats_frames().into_iter().map(|(_, text)| text).collect();
    let mut steps = sends(acks(&["SOL", "BTC", "ETH"]));
    for (slot, frame) in (1..).zip(&frames) {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Send(frame.clone()));
        steps.push(Step::Wait(Duration::from_millis(350)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC", "ETH"], steps, true));
    let expected = play(
        &frames
            .iter()
            .map(|text| (0, text.clone()))
            .collect::<Vec<_>>(),
    );
    let key = |row: &MarkRow| {
        (
            row.mark_price.clone(),
            row.mark_price_slot,
            row.oracle_price.clone(),
        )
    };
    run_phoenix(
        &runtime,
        "phoenix_mark_rotation",
        &["SOL", "BTC", "ETH"],
        &ws_url,
        &[("SEGMENT_SECONDS", Some("1"))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            for market in ["SOLUSDCP", "BTCUSDCP", "ETHUSDCP"] {
                let segments = mark_segments(root, market);
                assert!(segments.len() >= 2, "{market}: {segments:?}");
                assert!(segments.iter().all(|path| !is_open(path)), "{segments:?}");
                let windows: Vec<(i64, i64)> = segments.iter().map(|path| window(path)).collect();
                assert!(
                    windows.windows(2).all(|pair| pair[0].1 <= pair[1].0),
                    "{windows:?}"
                );
                // A file for every segment the frames fell in, as funding's
                // seeds have, though a frame can leave the mark unchanged.
                let funding = funding_segments(root, market);
                let starts = |paths: &[PathBuf]| -> Vec<i64> {
                    paths.iter().map(|path| window(path).0).collect()
                };
                assert_eq!(starts(&segments), starts(&funding), "{market}");
                assert!(segments.iter().all(|path| !rows(path).is_empty()));
                let mut seen: Vec<_> = mark_rows(root, market).iter().map(key).collect();
                seen.dedup();
                let symbol = market.trim_end_matches("USDCP");
                let want: Vec<_> = expected[symbol].iter().map(key).collect();
                assert_eq!(seen, want, "{market}");
            }
        },
    );
}

/// The writer's name for the stream is its directory and its header.
#[test]
fn the_mark_stream_is_named_mark() {
    assert_eq!(<MarkRow as StreamRow>::STREAM, "mark");
    let json: JsonValue = serde_json::from_str(MARK_SCHEMA).unwrap();
    assert_eq!(json["namespace"], "trade.phoenix.mark.v1");
}

/// SOL's mark writer fails on its first row; once it can write, the new
/// writer writes the market's next entry although the mark has not changed
/// since the dropped row, so the price is never missing from its files.
#[test]
fn a_new_mark_writer_writes_the_unchanged_mark() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let name = "phoenix_mark_reopen";
    let dir = std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("market_data/phoenix/mark/SOLUSDCP");
    let frame = stats_frames().remove(0).1;
    let slot = parse_stats(&frame).unwrap().slot.unwrap().0;
    // The same entries at later slots: nothing in the mark changes.
    let at = |later: u64| {
        frame.replacen(
            &format!(r#""slot":{slot},"#),
            &format!(r#""slot":{},"#, slot + later),
            1,
        )
    };
    let mut steps = sends(acks(&["SOL"]));
    let block = dir.clone();
    steps.push(Step::Do(Box::new(move || {
        FAILING.lock().unwrap().push(block)
    })));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    steps.push(Step::Send(frame.clone()));
    steps.push(Step::Wait(Duration::from_millis(1_500)));
    let unblock = dir.clone();
    steps.push(Step::Do(Box::new(move || {
        FAILING
            .lock()
            .unwrap()
            .retain(|failing| *failing != unblock);
    })));
    // Books keep the socket's data alive.
    for later in 1..=10 {
        steps.push(Step::Send(book_frame(
            "SOL",
            1 + later,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Send(at(later)));
        steps.push(Step::Wait(Duration::from_millis(300)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix(&runtime, name, &["SOL"], &ws_url, &[], |root, error| {
        assert!(
            error.to_string().contains("closed by the venue"),
            "{error:#}"
        );
        let sol = mark_rows(root, "SOLUSDCP");
        assert_eq!(sol.len(), 1, "{sol:?}");
        assert!(sol[0].slot > Some(i64::try_from(slot).unwrap()), "{sol:?}");
        assert_eq!(sol[0].mark_price, "55.39");
    });
}
