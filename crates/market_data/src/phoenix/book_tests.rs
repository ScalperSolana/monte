//! Book images that place themselves loosely: without a `slotIndex`, and
//! with a `bypassExecutionBand` flag beside levels that cannot be read.

use super::funding_tests::{funding_segments, stats_frames};
use super::parse::{WireFrame, parse_frame};
use super::tests::{
    Step, acks, assert_live_is_replay, fixture_root, market_rows, market_segments, phoenix_socket,
    record_field, rows, run_phoenix,
};
use crate::recorder_common::now_timestamp_ns;
use crate::test_env::{capturing_nats, segment_files};
use apache_avro::types::Value;
use apache_avro::{Reader, Schema};
use std::path::Path;
use tokio::time::Duration;

/// An image of `symbol` at `slot` whose `slotIndex` is `index` as JSON
/// text, or absent for `None`, with `bypassExecutionBand` as `flag` the
/// same way. `reordered` moves `coin` ahead of `channel`, so the frame
/// misses the parser's fast path.
fn image(
    symbol: &str,
    slot: u64,
    index: Option<&str>,
    flag: Option<&str>,
    (bids, asks): (&str, &str),
    reordered: bool,
) -> String {
    let index = index.map_or(String::new(), |index| format!(r#","slotIndex":{index}"#));
    let flag = flag.map_or(String::new(), |flag| {
        format!(r#","bypassExecutionBand":{flag}"#)
    });
    let head = if reordered {
        format!(r#"{{"coin":"{symbol}","channel":"l2Book""#)
    } else {
        format!(r#"{{"channel":"l2Book","coin":"{symbol}""#)
    };
    format!(
        r#"{head},"timestamp":1797567964,"slot":{slot}{index}{flag},"bids":{bids},"asks":{asks}}}"#
    )
}

const SOL_LEVELS: (&str, &str) = ("[[55.71,1.0]]", "[[56.0,1.0]]");
/// A three-element level: not a `[price, size]` pair.
const SOL_THREE_ELEMENTS: (&str, &str) = ("[[55.71,1.0,9]]", "[[56.0,1.0]]");
const BTC_LEVELS: (&str, &str) = ("[[44742.0,0.1314]]", "[[44743.0,0.5]]");

fn sol(slot: u64, index: Option<&str>, bid: &str) -> String {
    let bids = format!("[[{bid},1.0]]");
    image("SOL", slot, index, None, (&bids, "[[56.0,1.0]]"), false)
}

fn btc(slot: u64, index: Option<&str>) -> String {
    image("BTC", slot, index, None, BTC_LEVELS, false)
}

/// Phoenix's SDK (Rise 0.21.2, `L2BookMessage.slot_index: Option<u32>`)
/// lets an image leave its index out. Present (zero included, as a number
/// or a string), absent or `null`, the image reads, on the fast path, on
/// the routed one and, with levels that cannot be read, as a bad book that
/// still names its market and slot. An index that is there but not an
/// unsigned integer is still an error.
#[test]
fn a_book_index_may_be_present_zero_absent_or_null() {
    for (index, read) in [
        (Some("280"), Some(280)),
        (Some("0"), Some(0)),
        (Some(r#""7""#), Some(7)),
        (None, None),
        (Some("null"), None),
    ] {
        for reordered in [false, true] {
            let text = image("SOL", 9, index, None, SOL_LEVELS, reordered);
            let Ok(WireFrame::Book(book)) = parse_frame(&text) else {
                panic!("{text}")
            };
            assert_eq!(book.slot_index.map(|index| index.0), read, "{text}");
            let text = image("SOL", 9, index, None, SOL_THREE_ELEMENTS, reordered);
            let Ok(WireFrame::BadBook(book)) = parse_frame(&text) else {
                panic!("{text}")
            };
            assert_eq!(book.slot_index.map(|index| index.0), read, "{text}");
            assert_eq!(book.slot.0, 9);
        }
    }
    for index in ["-1", "1.5", r#""abc""#, "true", "[]"] {
        let text = image("SOL", 9, Some(index), None, SOL_LEVELS, false);
        assert!(parse_frame(&text).is_err(), "{text}");
    }
}

/// SOL sends images with and without an index, mixed within one slot and
/// once two in one read, while BTC publishes on, its own unindexed image
/// among them. None stops the recorder. Within a slot, an image whose
/// order against the last one is unknown (either index missing) is taken
/// in the order it came; one whose index is below the last known one is
/// still dropped, and so is any image of an older slot. Each row keeps its
/// index, or none, and the live stream is the packets replay builds.
#[test]
fn a_missing_book_index_never_stops_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    // Let the recorder's NATS connection settle.
    steps.push(Step::Wait(Duration::from_millis(200)));
    let pause = || Step::Wait(Duration::from_millis(100));
    for step in [
        Step::Send(sol(100, Some("5"), "55.71")),
        Step::Send(btc(100, Some("1"))),
        // Same slot, no index: taken in the order it came.
        Step::Send(sol(100, None, "55.72")),
        Step::Send(btc(101, Some("0"))),
        // One read: a null index, taken; then index 0, below 5: dropped.
        Step::Batch(vec![
            sol(100, Some("null"), "55.73"),
            sol(100, Some("0"), "55.6"),
        ]),
        Step::Send(sol(100, Some("6"), "55.74")),
        Step::Send(btc(101, None)),
        // A newer slot without an index, then index 0 in it.
        Step::Send(sol(101, None, "55.75")),
        Step::Send(sol(101, Some("0"), "55.76")),
        // An older slot, unindexed: dropped.
        Step::Send(sol(100, None, "55.61")),
        Step::Send(btc(102, Some("2"))),
    ] {
        steps.push(step);
        steps.push(pause());
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_missing_index",
        &["SOL", "BTC"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let index = |row: &Value| record_field(row, "slotIndex").clone();
            let known = |index: i32| Value::Union(1, Box::new(Value::Int(index)));
            let unknown = || Value::Union(0, Box::new(Value::Null));
            let sol = market_rows(root, "SOLUSDCP");
            let bids: Vec<f64> = sol.iter().map(best_bid).collect();
            assert_eq!(bids, [55.71, 55.72, 55.73, 55.74, 55.75, 55.76]);
            assert_eq!(
                sol.iter().map(index).collect::<Vec<_>>(),
                [
                    known(5),
                    unknown(),
                    unknown(),
                    known(6),
                    unknown(),
                    known(0)
                ]
            );
            let btc = market_rows(root, "BTCUSDCP");
            assert_eq!(
                btc.iter().map(index).collect::<Vec<_>>(),
                [known(1), known(0), unknown(), known(2)]
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            std::thread::sleep(Duration::from_millis(300));
            assert_live_is_replay(
                root,
                &payloads,
                (before_ns, after_ns),
                &[("PHOENIX.SOLUSDCP", 6), ("PHOENIX.BTCUSDCP", 4)],
            );
        },
    );
}

/// The checked-in SOL, BTC and ETH segments were written when `slotIndex`
/// was a plain int. Read with today's schema, every row is the row its own
/// schema reads, its index the int branch of the nullable field. Their
/// replay tests and golden signal files are unchanged.
#[test]
fn event_files_from_before_a_nullable_index_still_read() {
    let schema =
        Schema::parse_str(include_str!("../../schemas/phoenix_market_event.avsc")).unwrap();
    for market in ["SOLUSDCP", "BTCUSDCP", "ETHUSDCP"] {
        let paths = segment_files(&fixture_root().join("phoenix/events").join(market));
        assert!(!paths.is_empty(), "{market}");
        let mut indexes = 0;
        for path in paths {
            let file = || std::fs::File::open(&path).unwrap();
            let old = Reader::new(file()).unwrap();
            assert!(
                old.writer_schema()
                    .canonical_form()
                    .contains(r#"{"name":"slotIndex","type":"int"}"#),
                "{} was written with an int index",
                path.display()
            );
            let read_now: Vec<Value> = Reader::with_schema(&schema, file())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            let as_written = rows(&path);
            assert_eq!(read_now.len(), as_written.len());
            for (now, written) in read_now.into_iter().zip(as_written) {
                let Value::Record(mut fields) = written else {
                    panic!("a record")
                };
                for (name, value) in &mut fields {
                    if name == "slotIndex" {
                        let Value::Int(index) = value else {
                            panic!("{value:?}")
                        };
                        *value = Value::Union(1, Box::new(Value::Int(*index)));
                        indexes += 1;
                    }
                }
                assert_eq!(now, Value::Record(fields), "{}", path.display());
            }
        }
        assert!(indexes > 0, "{market}");
    }
}

/// A snapshot row's best bid.
fn best_bid(row: &Value) -> f64 {
    let Value::Union(0, snapshot) = record_field(row, "payload") else {
        panic!("a snapshot")
    };
    match record_field(snapshot, "bids") {
        Value::Array(levels) => match record_field(&levels[0], "price") {
            Value::Double(price) => *price,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// One policy for `bypassExecutionBand` whichever way the levels read:
/// absent, `null` or `false` is permitted, `true` stops the recorder (the
/// recorder never asks to bypass the band) and anything else is a malformed
/// flag that stops it too. A level that cannot be read does not hide the
/// flag, and neither does a missing index.
#[test]
fn the_band_flag_is_read_before_the_levels() {
    for reordered in [false, true] {
        for flag in [None, Some("null"), Some("false")] {
            let text = image("SOL", 9, Some("1"), flag, SOL_LEVELS, reordered);
            assert!(
                matches!(parse_frame(&text), Ok(WireFrame::Book(_))),
                "{text}"
            );
            let text = image("SOL", 9, Some("1"), flag, SOL_THREE_ELEMENTS, reordered);
            assert!(
                matches!(parse_frame(&text), Ok(WireFrame::BadBook(_))),
                "{text}"
            );
        }
        for levels in [SOL_LEVELS, SOL_THREE_ELEMENTS] {
            for index in [Some("1"), None] {
                let text = image("SOL", 9, index, Some("true"), levels, reordered);
                let error = parse_frame(&text).err().expect(&text);
                assert!(
                    error.to_string().contains("bypasses the execution band"),
                    "{text}: {error:#}"
                );
                for malformed in [r#""yes""#, "1", r#""true""#, "{}"] {
                    let text = image("SOL", 9, index, Some(malformed), levels, reordered);
                    let error = parse_frame(&text).err().expect(&text);
                    assert!(
                        error
                            .to_string()
                            .contains("bypassExecutionBand is neither a boolean nor null"),
                        "{text}: {error:#}"
                    );
                }
            }
        }
    }
}

/// An image that bypasses the band stops the recorder even when one of its
/// levels has three elements: it is never recorded as an empty book.
#[test]
fn a_three_element_level_cannot_hide_a_bypassing_image() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    for frame in [
        sol(1, Some("0"), "55.71"),
        btc(1, Some("1")),
        image("SOL", 2, Some("0"), Some("true"), SOL_THREE_ELEMENTS, false),
        btc(2, Some("1")),
    ] {
        steps.push(Step::Send(frame));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_hidden_band",
        &["SOL", "BTC"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("bypasses the execution band"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 1, "no empty book");
            assert_eq!(market_rows(root, "BTCUSDCP").len(), 1);
        },
    );
}

/// With `bypassExecutionBand: false`, an image with a three-element level
/// empties SOL's book alone: BTC records on, and SOL's next valid image
/// seeds it again. Each events segment's header names the band mode the
/// recorder subscribes; the funding stream's does not.
#[test]
fn with_a_permitted_flag_a_bad_level_unseeds_only_its_market() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["SOL", "BTC"]).into_iter().map(Step::Send).collect();
    for frame in [
        sol(1, Some("0"), "55.71"),
        btc(1, Some("1")),
        image(
            "SOL",
            2,
            Some("0"),
            Some("false"),
            SOL_THREE_ELEMENTS,
            false,
        ),
        btc(2, Some("1")),
        image("SOL", 3, Some("0"), Some("false"), SOL_LEVELS, false),
        btc(3, Some("1")),
        // SOL and BTC stats, so each has a funding segment.
        stats_frames().remove(0).1,
    ] {
        steps.push(Step::Send(frame));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "BTC"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_permitted_band",
        &["SOL", "BTC"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let sol = market_rows(root, "SOLUSDCP");
            let sizes: Vec<usize> = sol
                .iter()
                .map(|row| {
                    let Value::Union(0, snapshot) = record_field(row, "payload") else {
                        panic!("a snapshot")
                    };
                    match record_field(snapshot, "bids") {
                        Value::Array(levels) => levels.len(),
                        other => panic!("{other:?}"),
                    }
                })
                .collect();
            assert_eq!(sizes, [1, 0, 1]);
            assert_eq!(market_rows(root, "BTCUSDCP").len(), 3);
            for path in market_segments(root, "SOLUSDCP") {
                assert_eq!(
                    header(&path).get("execution_band").map(Vec::as_slice),
                    Some(&b"filtered"[..]),
                    "{}",
                    path.display()
                );
            }
            let funding = funding_segments(root, "SOLUSDCP");
            assert!(!funding.is_empty());
            for path in funding {
                assert!(!header(&path).contains_key("execution_band"));
            }
        },
    );
}

fn header(path: &Path) -> std::collections::HashMap<String, Vec<u8>> {
    Reader::new(std::fs::File::open(path).unwrap())
        .unwrap()
        .user_metadata()
        .clone()
}
