//! The mark at a receive time: fresh within the limit, stale after, and
//! missing before the first row and inside a hole between segments; never
//! a row received after the time.

use super::funding::ReadOptions;
use super::mark::{MARK_MAX_AGE_NS, MarkObservation, MarkReader};
use super::source_tests::{MARK_SCHEMA, live_headers, scratch, write_segment};
use crate::phoenix::mark::MarkRow;
use crate::phoenix::stream_writer::StreamRow;

const NS: i64 = 1_000_000_000;
const T0: i64 = 1_797_930_000 * NS;

fn sol_mark(received_ns: i64, mark: &str, ticks: i64) -> MarkRow {
    MarkRow {
        received_ns,
        venue_ns: received_ns / NS * NS,
        slot: Some(484_503_675),
        slot_index: Some(250),
        symbol: "SOL".to_owned(),
        mark_price: mark.to_owned(),
        mark_price_ticks: Some(ticks),
        mark_price_slot: Some(484_503_670),
        oracle_price: Some("56.775".to_owned()),
        mid_price: None,
        open_interest: None,
    }
}

#[test]
fn the_mark_reader_is_point_in_time() {
    let root = scratch("mark");
    let headers = live_headers("mark");
    // Segment one from T0 to T0+60 s, rows at +10 s and +20 s; a restart
    // hole until T0+90 s; segment two from there to T0+150 s, a row at
    // +100 s.
    write_segment(
        &root,
        "mark",
        (T0, Some(T0 + 60 * NS)),
        MARK_SCHEMA,
        &headers,
        vec![
            sol_mark(T0 + 10 * NS, "56.78", 5_678).to_avro(),
            sol_mark(T0 + 20 * NS, "56.79", 5_679).to_avro(),
        ],
    );
    write_segment(
        &root,
        "mark",
        (T0 + 90 * NS, Some(T0 + 150 * NS)),
        MARK_SCHEMA,
        &headers,
        vec![sol_mark(T0 + 100 * NS, "56.81", 5_681).to_avro()],
    );
    let reader = MarkReader::open(&root, "SOL", ReadOptions::default()).unwrap();
    assert_eq!(
        reader.spans(),
        [(T0, T0 + 60 * NS), (T0 + 90 * NS, T0 + 150 * NS)]
    );
    let at = |seconds: i64, nanos: i64| reader.as_of(T0 + seconds * NS + nanos, MARK_MAX_AGE_NS);
    // Before the first row, and before the first segment.
    assert_eq!(at(5, 0), MarkObservation::Missing);
    assert_eq!(at(-5, 0), MarkObservation::Missing);
    // Fresh from the row's receive time for 5 s; the next row only from its
    // own receive time.
    assert_eq!(
        at(10, 0),
        MarkObservation::Fresh {
            text: "56.78".to_owned(),
            ticks: Some(5_678),
            mark_price_slot: Some(484_503_670),
            venue_ns: T0 + 10 * NS,
            received_ns: T0 + 10 * NS,
            age_ns: 0,
        }
    );
    assert!(matches!(at(15, 0), MarkObservation::Fresh { age_ns, .. } if age_ns == 5 * NS));
    assert_eq!(
        at(15, 1),
        MarkObservation::Stale {
            last_received_ns: T0 + 10 * NS,
            age_ns: 5 * NS + 1
        }
    );
    assert!(
        matches!(at(20, -1), MarkObservation::Stale { last_received_ns, .. } if last_received_ns == T0 + 10 * NS)
    );
    assert!(matches!(at(20, 0), MarkObservation::Fresh { ref text, .. } if text == "56.79"));
    // Stale until the segment ends, then missing inside the hole, though
    // an older row exists, and missing after the next segment opens until
    // its own first row.
    assert!(matches!(at(59, 0), MarkObservation::Stale { .. }));
    assert_eq!(at(61, 0), MarkObservation::Missing);
    assert_eq!(at(89, 0), MarkObservation::Missing);
    assert_eq!(at(95, 0), MarkObservation::Missing);
    assert!(matches!(at(100, 0), MarkObservation::Fresh { ref text, .. } if text == "56.81"));
    assert_eq!(at(151, 0), MarkObservation::Missing);
    // Never a row received after the time asked.
    for t in (-10..160).map(|seconds| T0 + seconds * NS / 2) {
        if let MarkObservation::Fresh { received_ns, .. }
        | MarkObservation::Stale {
            last_received_ns: received_ns,
            ..
        } = reader.as_of(t, MARK_MAX_AGE_NS)
        {
            assert!(received_ns <= t, "{t}");
        }
    }
    // Fresh 5 s after each of the three rows, of 150 s: 15 s and 3 ns.
    let share = reader.fresh_share(T0, T0 + 150 * NS, MARK_MAX_AGE_NS);
    let expected = (15 * NS + 3) as f64 / (150 * NS) as f64;
    assert!((share - expected).abs() < 1e-12, "{share} {expected}");
    let _ = std::fs::remove_dir_all(&root);
}

/// kBONK's mark rows name it as Phoenix spells it, under the folder
/// `KBONKUSDCP`: the reader opens it by its symbol or folder and refuses a
/// row spelled otherwise.
#[test]
fn a_kbonk_mark_stream_opens_by_its_symbol_or_folder() {
    use super::source_tests::{kbonk_headers, write_segment_in};
    let kbonk = |symbol: &str, at: i64, ticks: i64| MarkRow {
        symbol: symbol.to_owned(),
        ..sol_mark(T0 + at * NS, "0.001914", ticks)
    };
    let root = scratch("kbonk_mark");
    write_segment_in(
        &root,
        "KBONKUSDCP",
        "mark",
        (T0, Some(T0 + 60 * NS)),
        MARK_SCHEMA,
        &kbonk_headers("mark"),
        vec![
            kbonk("kBONK", 10, 1_914).to_avro(),
            kbonk("kBONK", 20, 1_915).to_avro(),
        ],
    );
    for name in ["kBONK", "KBONKUSDCP"] {
        let reader = MarkReader::open(&root, name, ReadOptions::default())
            .unwrap_or_else(|error| panic!("{name}: {error:#}"));
        assert!(
            matches!(
                reader.as_of(T0 + 15 * NS, MARK_MAX_AGE_NS),
                MarkObservation::Fresh {
                    ticks: Some(1_914),
                    ..
                }
            ),
            "{name}"
        );
    }
    let upper = scratch("kbonk_mark_upper");
    write_segment_in(
        &upper,
        "KBONKUSDCP",
        "mark",
        (T0, Some(T0 + 60 * NS)),
        MARK_SCHEMA,
        &kbonk_headers("mark"),
        vec![kbonk("KBONK", 10, 1_914).to_avro()],
    );
    let error = format!(
        "{:#}",
        MarkReader::open(&upper, "kBONK", ReadOptions::default()).unwrap_err()
    );
    assert!(error.contains("row 0 is KBONK's, not kBONK's"), "{error}");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&upper);
}
