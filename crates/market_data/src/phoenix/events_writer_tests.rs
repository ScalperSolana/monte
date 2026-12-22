//! The events writer's timed flush, where a run's last segments end, and
//! closing every writer at once.

use super::events_writer::{EventsBackend, FeedStop, SLOW_CLOSE, close_at_feed_stop};
use super::funding_tests::{funding_segments, stats_frames};
use super::mark_tests::mark_segments;
use super::outage_tests::segment;
use super::record::PhoenixPayload;
use super::tests::{Step, acks, book_frame, market_segments, phoenix_socket, rows, run_phoenix};
use crate::avro_files::parse_avro_file_name;
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::level_events::{Level, LevelPayload};
use crate::recorder_common::now_timestamp_ns;
use crate::replay::HistoricalMarketDataReader;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use apache_avro::types::Value;
use apache_avro::{Codec, Reader, Schema};
use monte_core::InstrumentId;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

const SECOND: i64 = 1_000_000_000;

static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Row","fields":[{"name":"timestampNs","type":"long"}]}"#,
    )
    .unwrap()
});

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("phoenix-writer-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

fn rotating(root: &Path, recording_start_ns: i64) -> RotatingAvroWriter {
    RotatingAvroWriter::new(RotatingWriterSpec {
        schema: &SCHEMA,
        codec: Codec::Null,
        dataset_dir: root.to_path_buf(),
        market_dir: "TEST".to_owned(),
        metadata: Vec::new(),
        recording_start_ns,
        segment_duration: Some(Duration::from_secs(900)),
        label: "Test",
    })
}

fn backend(root: &Path, recording_start_ns: i64, stop: &FeedStop) -> EventsBackend {
    EventsBackend::new(
        rotating(root, recording_start_ns),
        stop.clone(),
        Some(Duration::from_secs(5)),
        root.join("TEST"),
    )
}

fn row(timestamp_ns: i64) -> Value {
    Value::Record(vec![("timestampNs".to_owned(), Value::Long(timestamp_ns))])
}

/// Every Avro file under `dir`, finalized or not.
fn files(dir: &Path) -> Vec<PathBuf> {
    crate::test_env::segment_files(dir)
}

/// A finalized file's `(start, stop)`.
fn window(path: &Path) -> (i64, i64) {
    let window = parse_avro_file_name(path).unwrap();
    (
        window.start_ns,
        window.stop_ns.expect("a finalized segment"),
    )
}

/// A recorder killed after a flush keeps the flushed rows: the next run
/// finalizes the file it left open, named for its last row. Before the
/// interval has passed nothing is flushed, and a kill then loses the rows,
/// as every row was lost before this flush existed.
#[test]
fn a_killed_recorder_keeps_rows_older_than_the_flush_interval() {
    let root = temp_root("killed");
    let start = 10 * 900 * SECOND;
    let mut writer = backend(&root, start, &FeedStop::default());
    writer.append(start + SECOND, row(start + SECOND)).unwrap();
    writer
        .append(start + 2 * SECOND, row(start + 2 * SECOND))
        .unwrap();
    writer
        .flush_if_due(Instant::now() + Duration::from_secs(4))
        .unwrap();
    assert_eq!(writer.flushes, 0, "not due before the interval");
    writer
        .flush_if_due(Instant::now() + Duration::from_secs(5))
        .unwrap();
    assert_eq!(writer.flushes, 1);
    // A row after the flush is still in memory when the process dies.
    writer
        .append(start + 3 * SECOND, row(start + 3 * SECOND))
        .unwrap();
    std::mem::forget(writer);

    let _next_run = rotating(&root, start + 60 * SECOND);
    let kept = files(&root);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(window(&kept[0]), (start, start + 2 * SECOND));
    let rows = Reader::new(std::fs::File::open(&kept[0]).unwrap())
        .unwrap()
        .count();
    assert_eq!(rows, 2);
    let _ = std::fs::remove_dir_all(&root);
}

/// A market with no rows since its last flush is not flushed again, and
/// its next row is flushed once the interval has passed since that flush.
#[test]
fn an_idle_market_is_not_flushed_again() {
    let root = temp_root("idle");
    let start = 10 * 900 * SECOND;
    let mut writer = backend(&root, start, &FeedStop::default());
    writer.append(start + SECOND, row(start + SECOND)).unwrap();
    writer
        .flush_if_due(Instant::now() + Duration::from_secs(5))
        .unwrap();
    for seconds in [5, 6, 60, 3_600] {
        writer
            .flush_if_due(Instant::now() + Duration::from_secs(seconds))
            .unwrap();
    }
    assert_eq!(writer.flushes, 1, "idle ticks flush nothing");
    writer
        .append(start + 70 * SECOND, row(start + 70 * SECOND))
        .unwrap();
    writer
        .flush_if_due(Instant::now() + Duration::from_secs(4))
        .unwrap();
    assert_eq!(writer.flushes, 1, "not due: the last flush just returned");
    writer
        .flush_if_due(Instant::now() + Duration::from_secs(5))
        .unwrap();
    assert_eq!(writer.flushes, 2);
    writer.close().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// A failed flush is the writer's failure, reported at the next append or
/// rotation as a failed append is: the recorder stops rather than going on
/// with rows it cannot write.
#[test]
fn a_flush_failure_degrades_like_an_append_failure() {
    let root = temp_root("flush-failure");
    let start = now_timestamp_ns().unwrap();
    let mut backend = EventsBackend::new(
        rotating(&root, start),
        FeedStop::default(),
        Some(Duration::ZERO),
        root.join("TEST"),
    );
    backend.fail_flush = true;
    let mut writer = BackgroundAvroWriter::spawn("test", "test-flush", backend).unwrap();
    writer.append(start + 1, row(start + 1)).unwrap();
    writer.close_expired(start + 2).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let error = loop {
        match writer.close_expired(start + 3) {
            Err(error) => break error,
            Ok(()) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            Ok(()) => panic!("the failed flush was never reported"),
        }
    };
    assert!(
        format!("{error:#}").contains("injected flush failure"),
        "{error:#}"
    );
    assert!(writer.release().is_ok(), "nothing held");
    writer.hold(start + 4, row(start + 4));
    assert!(writer.release().is_err());
    assert!(writer.close().is_err());
    drop(writer);
    let _ = std::fs::remove_dir_all(&root);
}

/// `PHOENIX_EVENTS_FLUSH_SECONDS`: 15 s when unset, whole seconds, `0`
/// for no timed flush, and anything else refused at startup.
#[test]
fn the_flush_interval_is_read_from_the_environment() {
    let read = |value: Option<&str>| {
        let mut read = None;
        crate::test_env::with_env(&[("PHOENIX_EVENTS_FLUSH_SECONDS", value)], || {
            read = Some(super::config::events_flush_env());
        });
        read.unwrap()
    };
    assert_eq!(read(None).unwrap(), Some(Duration::from_secs(15)));
    assert_eq!(read(Some("30")).unwrap(), Some(Duration::from_secs(30)));
    assert_eq!(read(Some("0")).unwrap(), None);
    for bad in ["-1", "2.5", "five"] {
        assert!(read(Some(bad)).is_err(), "{bad}");
    }
}

/// The last segment of a run ends where the feed stopped, not later, and
/// never at or before its last row: a row stamped after the stop (an
/// anchor taken as the loop ended, or a receive clock a little ahead) ends
/// it just past that row.
#[test]
fn a_late_close_never_ends_before_its_last_row() {
    let root = temp_root("last-row");
    let start = 10 * 900 * SECOND;
    let stop = FeedStop::default();
    stop.set(start + 20 * SECOND);
    let mut before = rotating(&root.join("before"), start);
    before.append(start + SECOND, row(start + SECOND)).unwrap();
    close_at_feed_stop(&mut before, &stop, Some(start + SECOND)).unwrap();
    assert_eq!(
        window(&files(&root.join("before"))[0]),
        (start, start + 20 * SECOND)
    );
    let mut after = rotating(&root.join("after"), start);
    after
        .append(start + 25 * SECOND, row(start + 25 * SECOND))
        .unwrap();
    close_at_feed_stop(&mut after, &stop, Some(start + 25 * SECOND)).unwrap();
    assert_eq!(
        window(&files(&root.join("after"))[0]),
        (start, start + 25 * SECOND + 1)
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// How long each writer's close takes in the slow-stop runs.
const SLOW: Duration = Duration::from_millis(1_500);

/// What a slow-stop run saw: when the local Phoenix closed the socket,
/// and when the recorder had returned.
struct SlowStop {
    closed_ns: i64,
    returned_ns: i64,
}

/// Run the recorder on SOL and BTC against a local Phoenix that sends each
/// a book image, then a stats frame, then closes the socket, with every
/// writer's close taking [`SLOW`]; hand the run's root to `check`.
fn slow_stop(name: &str, check: impl FnOnce(&Path, SlowStop)) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let closed = Arc::new(AtomicI64::new(0));
    let closed_at = Arc::clone(&closed);
    let stats = stats_frames();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    steps.extend([
        Step::Wait(Duration::from_millis(200)),
        Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[[55.72,1.0]]")),
        Step::Send(book_frame(
            "BTC",
            1,
            0,
            "[[44742.0,0.1]]",
            "[[44743.0,0.5]]",
        )),
        Step::Send(stats[0].1.clone()),
        Step::Wait(Duration::from_millis(300)),
        Step::Do(Box::new(move || {
            closed_at.store(now_timestamp_ns().unwrap(), Ordering::Release);
        })),
    ]);
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    // `with_recorder_env`'s root for `name`.
    let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
    SLOW_CLOSE.lock().unwrap().push((root.clone(), SLOW));
    run_phoenix(
        &runtime,
        name,
        &["SOL", "BTC"],
        &ws_url,
        &[],
        |root, error| {
            let returned_ns = now_timestamp_ns().unwrap();
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            check(
                root,
                SlowStop {
                    closed_ns: closed.load(Ordering::Acquire),
                    returned_ns,
                },
            );
        },
    );
    SLOW_CLOSE
        .lock()
        .unwrap()
        .retain(|(slowed, _)| *slowed != root);
}

/// The newest row's receive time in a Phoenix segment.
fn last_received(path: &Path) -> i64 {
    rows(path)
        .iter()
        .map(
            |row| match super::tests::record_field(row, "receivedTimestampNs") {
                Value::Long(received) => *received,
                other => panic!("{other:?}"),
            },
        )
        .max()
        .unwrap()
}

/// On slow storage each writer closes well after the socket closed. Every
/// last segment, events, funding and mark, is still named for when the feed
/// stopped reading, just after the socket closed and past its last row.
#[test]
fn the_last_segment_stops_where_the_feed_stopped_reading() {
    slow_stop("phoenix_slow_stop_names", |root, run| {
        let mut segments = market_segments(root, "SOLUSDCP");
        segments.extend(market_segments(root, "BTCUSDCP"));
        assert_eq!(segments.len(), 2, "{segments:?}");
        let mut funding = funding_segments(root, "SOLUSDCP");
        funding.extend(funding_segments(root, "BTCUSDCP"));
        assert!(!funding.is_empty(), "the stats frame's seeds");
        segments.extend(funding);
        for market in ["SOLUSDCP", "BTCUSDCP"] {
            let mark = mark_segments(root, market);
            assert_eq!(mark.len(), 1, "the stats frame's {market} mark: {mark:?}");
            segments.extend(mark);
        }
        let stops: Vec<i64> = segments.iter().map(|path| window(path).1).collect();
        for (path, stop) in segments.iter().zip(&stops) {
            assert!(*stop > last_received(path), "{path:?} ends at its last row");
            assert!(
                *stop >= run.closed_ns && *stop - run.closed_ns < 500_000_000,
                "{path:?} ends {} ms after the socket closed",
                (*stop - run.closed_ns) / 1_000_000
            );
        }
        assert!(
            stops.iter().all(|stop| *stop == stops[0]),
            "one stop: {stops:?}"
        );
        assert!(run.returned_ns - run.closed_ns >= SLOW.as_nanos() as i64);
    });
}

/// The six writers of two markets (events, funding and mark) close at
/// once: the slow stop costs the run about one close, not six.
#[test]
fn writers_close_in_parallel() {
    slow_stop("phoenix_slow_stop_parallel", |root, run| {
        for market in ["SOLUSDCP", "BTCUSDCP"] {
            assert_eq!(market_segments(root, market).len(), 1, "{market}");
            assert!(!funding_segments(root, market).is_empty(), "{market}");
            assert_eq!(mark_segments(root, market).len(), 1, "{market}");
        }
        let closing = Duration::from_nanos((run.returned_ns - run.closed_ns) as u64);
        assert!(closing >= SLOW, "every close was slow: {closing:?}");
        assert!(
            closing < 2 * SLOW,
            "the closes ran one after another: {closing:?}"
        );
    });
}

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

/// Replay across the hole after a slow stop unseeds SOL where the feed
/// stopped, not where its slow writer got round to closing: the book is
/// not current in time the recorder did not see.
#[test]
fn a_slow_stop_unseeds_where_the_feed_stopped() {
    slow_stop("phoenix_slow_stop_replay", |root, run| {
        let recorded = market_segments(root, "SOLUSDCP");
        let (first, stop) = window(&recorded[0]);
        // The next run, a minute later.
        let restart = stop + 60 * SECOND;
        segment(
            root,
            restart,
            restart + 60 * SECOND,
            vec![(restart + SECOND, image(55.80))],
        );
        let packets = HistoricalMarketDataReader::new(Some(root.join("market_data")))
            .unwrap()
            .load_packets(
                &InstrumentId::from("PHOENIX.SOLUSDCP"),
                first as u64,
                (restart + 60 * SECOND) as u64,
            )
            .unwrap();
        let unseeded: Vec<i64> = packets
            .iter()
            .filter(|packet| {
                packet.updates()[0]
                    .as_book_snapshot()
                    .is_some_and(|book| book.bids.is_empty() && book.asks.is_empty())
            })
            .map(|packet| packet.timestamp() as i64)
            .collect();
        assert_eq!(unseeded, [stop], "one unseed, at the file name's stop");
        assert!(
            stop - run.closed_ns < 500_000_000,
            "the unseed is {} ms after the socket closed",
            (stop - run.closed_ns) / 1_000_000
        );
        assert_eq!(packets.len(), 3, "the image, the unseed, the next image");
    });
}

/// What the timed flush costs on disk: each segment in
/// `PHOENIX_FLUSH_COST_FILES` (paths, space separated) is written again
/// from its rows at zstd's default level and at 19, in 1 MB blocks only,
/// then also cut where a flush every 5, 15, 30 and 60 s on the 1 s tick
/// would cut it. Prints bytes and blocks of each. Run by hand:
/// `PHOENIX_FLUSH_COST_FILES="..." cargo test -p monte-market-data --lib
/// flush_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn flush_cost() {
    use apache_avro::{Writer, ZstandardSettings};
    let paths = std::env::var("PHOENIX_FLUSH_COST_FILES").unwrap();
    for path in paths.split_whitespace() {
        let reader = Reader::new(std::fs::File::open(path).unwrap()).unwrap();
        let schema = reader.writer_schema().clone();
        let rows: Vec<Value> = reader.map(Result::unwrap).collect();
        let received: Vec<i64> = rows
            .iter()
            .map(
                |row| match super::tests::record_field(row, "receivedTimestampNs") {
                    Value::Long(received) => *received,
                    other => panic!("{other:?}"),
                },
            )
            .collect();
        for level in [0, 19] {
            let mut line = format!("{path}: {} rows, zstd level {level}:", rows.len());
            let mut whole = 0;
            for every in [None, Some(5), Some(15), Some(30), Some(60)] {
                let marker = [0x5a; 16];
                let mut writer = Writer::builder()
                    .schema(&schema)
                    .writer(Vec::new())
                    .codec(Codec::Zstandard(ZstandardSettings::new(level)))
                    .block_size(crate::avro_files::AVRO_BLOCK_SIZE)
                    .marker(marker)
                    .build();
                let mut flushed_at = received.first().copied().unwrap_or_default();
                for (row, at) in rows.iter().zip(&received) {
                    // The first 1 s tick at or after the interval has passed:
                    // the rows before this one form a block.
                    if let Some(every) = every {
                        let due = (flushed_at + every * SECOND + SECOND - 1) / SECOND * SECOND;
                        if *at >= due {
                            writer.flush().unwrap();
                            flushed_at = due;
                        }
                    }
                    writer.append(row.clone()).unwrap();
                }
                let bytes = writer.into_inner().unwrap();
                // Each block ends with the marker; so does the header.
                let blocks = bytes.windows(16).filter(|window| *window == marker).count() - 1;
                match every {
                    None => {
                        whole = bytes.len();
                        line += &format!(" 1 MB blocks {} bytes in {blocks} blocks;", bytes.len());
                    }
                    Some(every) => {
                        line += &format!(
                            " {every} s {} bytes in {blocks} blocks ({:.2}x);",
                            bytes.len(),
                            bytes.len() as f64 / whole as f64
                        );
                    }
                }
            }
            eprintln!("{line}");
        }
    }
}
