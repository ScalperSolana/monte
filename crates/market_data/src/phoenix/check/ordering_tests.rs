//! The ordering measurement: lead and lag by `(slot, slotIndex)`, rows of
//! one read, runs split at holes, undos by older and repeated images, and
//! the checked-in SOL recording.

use super::archive::Archive;
use super::ordering::{Event, Key, Ordering, Row, SECOND_NS, quantiles};
use super::ordering_read::{RunStarts, ordering_row, read_runs};
use apache_avro::types::Value;
use std::path::Path;

const MS: i64 = 1_000_000;

fn image(received_ms: i64, key: Key, bid: f64, ask: f64) -> Row {
    Row {
        received_ns: received_ms * MS,
        key: Some(key),
        event: Event::Image(Some((bid, ask))),
    }
}

fn trade(received_ms: i64, key: Option<Key>, id: i64, buy: bool, price: f64) -> Row {
    Row {
        received_ns: received_ms * MS,
        key,
        event: Event::Trade { id, buy, price },
    }
}

fn measure(runs: &[Vec<Row>]) -> Ordering {
    Ordering::measure("SOLUSDCP", runs)
}

/// Every trade lands in exactly one placement bucket, so they add up.
fn assert_placed_once(ordering: &Ordering) {
    assert_eq!(
        ordering.through
            + ordering.between
            + ordering.unexplained
            + ordering.unplaced
            + ordering.unkeyed_trades,
        ordering.trades,
        "{ordering:?}"
    );
}

/// A trade led by its image by 350 ms, a trade the book showed 10 ms
/// before it arrived, and a trade sharing a read with the image that
/// shows it, the image first in the read: that one applies book first.
#[test]
fn lead_and_lag_are_measured_from_the_first_image_at_or_past_the_trade() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 2)), 1, true, 101.0),
        image(450, (11, 0), 99.0, 102.0),
        image(500, (12, 4), 99.0, 102.0),
        trade(510, Some((12, 1)), 2, false, 99.0),
        image(900, (13, 0), 99.5, 102.0),
        trade(900, Some((12, 9)), 3, false, 99.0),
        image(1_400, (14, 0), 99.5, 102.0),
    ];
    let ordering = measure(&[run]);
    assert_eq!(ordering.trades, 3);
    assert_eq!(ordering.trade_first_ns, vec![350 * MS]);
    assert_eq!(ordering.book_first_ns, vec![10 * MS, 0]);
    assert_eq!(ordering.same_read, 1);
    assert_eq!(ordering.same_key, 0);
    assert_eq!(ordering.never_shown, 0);
    assert_eq!(ordering.through, 3);
    assert_placed_once(&ordering);
}

/// In one read the row order decides: a trade before the image in the read
/// leads it by 0 ms. An image at exactly the trade's key is counted as a
/// tie, and is the first image at or past the trade.
#[test]
fn a_tie_on_the_key_and_a_trade_first_in_its_read_are_counted() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 2)), 1, true, 101.0),
        image(100, (10, 2), 99.0, 101.5),
        image(600, (11, 0), 99.0, 101.5),
    ];
    let ordering = measure(&[run]);
    assert_eq!(ordering.trade_first_ns, vec![0]);
    assert!(ordering.book_first_ns.is_empty());
    assert_eq!((ordering.same_read, ordering.same_key), (1, 1));
    // The image at the trade's own key shows it: nothing is undone.
    assert_eq!(ordering.undone, 0);
}

/// A trade with no image at or past it before its run ends is never
/// shown, and the next run's images are not matched to it: replay unseeds
/// the book at the hole.
#[test]
fn nothing_is_matched_across_a_hole_between_runs() {
    let first = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 2)), 1, true, 101.0),
    ];
    let second = vec![
        image(5_000, (30, 0), 99.0, 101.0),
        image(5_500, (31, 0), 99.0, 101.0),
    ];
    let ordering = measure(&[first.clone(), second.clone()]);
    assert_eq!(ordering.runs, 2);
    assert_eq!(ordering.never_shown, 1);
    assert!(ordering.trade_first_ns.is_empty());
    assert_eq!(ordering.unplaced, 1);
    assert_eq!(ordering.span_ns, 100 * MS + 500 * MS);
    assert_placed_once(&ordering);

    // Read as one run, the trade would be shown 4.9 s later.
    let joined = measure(&[[first, second].concat()]);
    assert_eq!(joined.trade_first_ns, vec![4_900 * MS]);
}

/// An older image arriving after a trade undoes it until an image at or
/// past the trade comes; one repeating the key of the image before it is
/// counted apart, and an undo still open when the run ends lasts to it.
#[test]
fn undos_by_older_and_repeated_images_are_measured() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 5)), 1, false, 99.0),
        // Older than the trade, newer than the image before: a delayed image.
        image(160, (10, 3), 99.0, 101.0),
        image(700, (11, 0), 98.5, 101.0),
        trade(800, Some((11, 2)), 2, false, 98.5),
        // The image before, again.
        image(2_000, (11, 0), 98.5, 101.0),
        image(2_400, (12, 0), 98.0, 101.0),
        trade(2_500, Some((12, 6)), 3, false, 98.0),
        image(2_510, (12, 1), 98.0, 101.0),
    ];
    let ordering = measure(&[run]);
    assert_eq!(ordering.undone, 3);
    assert_eq!(ordering.undone_by_repeat, 1);
    assert_eq!(ordering.undo_to_run_end, 1);
    assert_eq!(
        ordering.shown_before_undo_ns,
        vec![60 * MS, 1_200 * MS, 10 * MS]
    );
    assert_eq!(ordering.undo_ns, vec![540 * MS, 400 * MS, 0]);
    assert_eq!(ordering.time_in_undo_ns, 940 * MS);
    assert_eq!(ordering.never_shown, 1);
}

/// An undo lasts until an image at or past the trade, however many older
/// images come first. One no such image ends lasts to the run's last row,
/// whatever that row is, and a recorder's own empty image (no place in slot
/// order) neither undoes a trade nor ends an undo. A trade whose image just
/// before in slot order was received after it is counted, placed or not.
#[test]
fn an_undo_lasts_until_an_image_at_or_past_the_trade() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 5)), 1, false, 99.0),
        // Two older images in a row: the undo goes on through both.
        image(150, (10, 3), 99.0, 101.0),
        image(400, (10, 4), 99.0, 101.0),
        image(900, (11, 0), 98.5, 101.0),
        trade(1_000, Some((11, 3)), 2, false, 98.5),
        // Older than trade 2; no image at or past it follows.
        image(1_100, (11, 1), 98.5, 101.0),
        trade(1_600, Some((11, 2)), 3, false, 98.5),
        Row {
            received_ns: 2_000 * MS,
            key: None,
            event: Event::Image(None),
        },
    ];
    let ordering = measure(&[run]);
    assert_eq!(ordering.images, 6);
    assert_eq!(ordering.undone, 2);
    assert_eq!(ordering.undone_by_repeat, 0);
    assert_eq!(ordering.undo_to_run_end, 1);
    assert_eq!(ordering.shown_before_undo_ns, vec![50 * MS, 100 * MS]);
    assert_eq!(ordering.undo_ns, vec![750 * MS, 900 * MS]);
    assert_eq!(ordering.time_in_undo_ns, 1_650 * MS);
    assert_eq!(ordering.trade_first_ns, vec![800 * MS]);
    assert_eq!(ordering.never_shown, 2);
    assert_eq!(ordering.late_prior_image, 2);
    assert_eq!((ordering.through, ordering.unplaced), (1, 2));
    assert_placed_once(&ordering);
}

/// Two trades undone by the same older image are two undos, but the time
/// and clock samples inside an undo count that stretch once.
#[test]
fn undos_of_one_older_image_count_its_time_once() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, Some((10, 2)), 1, false, 99.0),
        trade(120, Some((10, 4)), 2, false, 99.0),
        image(1_200, (10, 1), 99.0, 101.0),
        image(2_700, (11, 0), 98.5, 101.0),
    ];
    let ordering = measure(&[run]);
    assert_eq!(ordering.undone, 2);
    assert_eq!(ordering.undo_ns, vec![1_500 * MS, 1_500 * MS]);
    assert_eq!(ordering.time_in_undo_ns, 1_500 * MS);
    assert_eq!((ordering.samples, ordering.samples_in_undo), (2, 1));
}

/// Runs start only after a hole between segments. The first segments of
/// SOL in a recording of the release recorder under injected faults, as
/// named: a rotation at 10:00 continues the run, a venue reset at 10:14
/// left a 1.3 s hole, and a stop and a kill during the next run's startup
/// at 10:55 left one 26.5 s hole between them, so one new run. A segment
/// inside a longer one does not move where the run has reached, and one
/// starting exactly there continues it.
#[test]
fn runs_start_only_after_a_hole_between_segments() {
    let starts = |segments: &[(i64, i64)]| {
        let mut runs = RunStarts::default();
        segments
            .iter()
            .map(|(start, stop)| runs.starts_run(*start, *stop))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        starts(&[
            (1_798_019_430_419_831_037, 1_798_020_000_000_000_000),
            (1_798_020_000_000_000_000, 1_798_020_841_237_805_930),
            (1_798_020_842_584_328_585, 1_798_020_900_000_000_000),
            (1_798_020_900_000_000_000, 1_798_021_800_000_000_000),
            (1_798_021_800_000_000_000, 1_798_022_700_000_000_000),
            (1_798_022_700_000_000_000, 1_798_023_304_747_616_008),
            (1_798_023_331_199_121_688, 1_798_023_600_000_000_000),
            (1_798_023_600_000_000_000, 1_798_023_901_571_283_790),
        ]),
        [true, false, true, false, false, false, true, false]
    );
    assert_eq!(
        starts(&[
            (100, 1_000),
            (200, 500),
            (600, 700),
            (1_000, 1_100),
            (1_101, 1_200)
        ]),
        [true, false, false, false, true]
    );
}

/// The clock samples inside an undo, counted by walking the merged undos
/// once, equal a count tick by tick.
#[test]
fn clock_samples_inside_undos_match_a_tick_by_tick_count() {
    let mut run = vec![image(0, (10, 0), 99.0, 101.0)];
    let mut undos = Vec::new();
    for step in 0..40_i64 {
        let at = 300 + step * 1_700;
        let slot = 11 + step * 2;
        run.push(trade(at, Some((slot, 1)), step, true, 101.0));
        run.push(image(at + 50, (slot - 1, 0), 99.0, 101.0));
        let shown = at + 50 + (step % 5) * 400;
        run.push(image(shown, (slot + 1, 0), 99.0, 101.0));
        undos.push(((at + 50) * MS, shown * MS));
    }
    let ordering = measure(&[run.clone()]);
    let first = run[0].received_ns;
    let last = run.last().unwrap().received_ns;
    let (mut samples, mut inside) = (0, 0);
    let mut tick = (first / SECOND_NS + 1) * SECOND_NS;
    while tick <= last {
        samples += 1;
        if undos
            .iter()
            .any(|(start, end)| tick >= *start && tick < *end)
        {
            inside += 1;
        }
        tick += SECOND_NS;
    }
    assert_eq!(
        (ordering.samples, ordering.samples_in_undo),
        (samples, inside)
    );
    assert!(inside > 0 && inside < samples, "{inside} of {samples}");
}

/// Trades with no place in slot order are counted, not placed.
#[test]
fn unkeyed_trades_are_counted_apart() {
    let run = vec![
        image(0, (10, 0), 99.0, 101.0),
        trade(100, None, 1, true, 101.0),
        image(400, (11, 0), 99.0, 101.0),
    ];
    let ordering = measure(&[run]);
    assert_eq!((ordering.trades, ordering.unkeyed_trades), (1, 1));
    assert!(ordering.trade_first_ns.is_empty() && ordering.book_first_ns.is_empty());
    assert_placed_once(&ordering);
}

/// A trade against an image showing one side or none has no touch to be
/// placed by, so it is unplaced, not at or through a touch.
#[test]
fn a_trade_against_a_one_sided_image_is_unplaced() {
    let run = vec![
        Row {
            received_ns: 0,
            key: Some((10, 0)),
            event: Event::Image(None),
        },
        trade(100, Some((10, 2)), 1, true, 101.0),
        image(500, (11, 0), 99.0, 101.0),
    ];
    let ordering = measure(&[run]);
    assert_eq!((ordering.through, ordering.unplaced), (0, 1));
    assert_eq!(ordering.trade_first_ns, vec![400 * MS]);
    assert_placed_once(&ordering);
}

/// A row as archived, its `slotIndex` a union with null as the schema has it.
fn archived(event: &str, slot: i64, index: Option<i32>, payload: Vec<(&str, Value)>) -> Value {
    let field = |(name, value): (&str, Value)| (name.to_owned(), value);
    Value::Record(
        [
            ("receivedTimestampNs", Value::Long(7 * MS)),
            ("sourceSequence", Value::Long(864_098)),
            ("eventType", Value::Enum(0, event.to_owned())),
            ("slot", Value::Long(slot)),
            (
                "slotIndex",
                match index {
                    Some(index) => Value::Union(1, Box::new(Value::Int(index))),
                    None => Value::Union(0, Box::new(Value::Null)),
                },
            ),
            (
                "payload",
                Value::Record(payload.into_iter().map(field).collect()),
            ),
        ]
        .into_iter()
        .map(field)
        .collect(),
    )
}

fn levels(prices: &[f64]) -> Value {
    Value::Array(
        prices
            .iter()
            .map(|price| Value::Record(vec![("price".to_owned(), Value::Double(*price))]))
            .collect(),
    )
}

/// A row is placed in slot order by its `(slot, slotIndex)`, except the
/// recorder's own rows (slot 0, even with a `slotIndex`) and rows with no
/// `slotIndex`. An image keeps its best bid and ask only when it shows both.
#[test]
fn rows_the_recorder_made_have_no_place_in_slot_order() {
    let book = |bids: &[f64], asks: &[f64]| vec![("bids", levels(bids)), ("asks", levels(asks))];
    let row = |value: Value| ordering_row(&value).unwrap();
    assert_eq!(
        row(archived(
            "Snapshot",
            412,
            Some(3),
            book(&[99.0, 98.0], &[101.0])
        )),
        Row {
            received_ns: 7 * MS,
            key: Some((412, 3)),
            event: Event::Image(Some((99.0, 101.0))),
        }
    );
    assert_eq!(
        row(archived("Snapshot", 0, Some(3), book(&[99.0], &[101.0]))).key,
        None
    );
    assert_eq!(
        row(archived("Snapshot", 0, Some(0), book(&[], &[]))),
        Row {
            received_ns: 7 * MS,
            key: None,
            event: Event::Image(None),
        }
    );
    assert_eq!(
        row(archived("Snapshot", 412, Some(4), book(&[99.0], &[]))).event,
        Event::Image(None)
    );
    let print = vec![
        ("side", Value::Enum(1, "Sell".to_owned())),
        ("price", Value::Double(98.5)),
    ];
    assert_eq!(
        row(archived("Trade", 412, None, print.clone())),
        Row {
            received_ns: 7 * MS,
            key: None,
            event: Event::Trade {
                id: 864_098,
                buy: false,
                price: 98.5,
            },
        }
    );
    assert_eq!(
        row(archived("Trade", 412, Some(5), print)).key,
        Some((412, 5))
    );
}

#[test]
fn quantiles_give_nearest_rank_percentiles_in_ms() {
    let values: Vec<i64> = (1..=100).map(|ms| ms * MS).collect();
    assert_eq!(
        quantiles(&values),
        "n=100 p50=50.000 p90=90.000 p99=99.000 max=100.000"
    );
    assert_eq!(quantiles(&[]), "n=0");
}

fn root(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

#[test]
fn alignment_reads_montes_live_sol_fixture() {
    let archive = Archive::open(&root("market_data")).unwrap();
    let runs = read_runs(&archive, "SOLUSDCP", (i64::MIN, i64::MAX)).unwrap();
    assert_eq!(runs.len(), 1);
    let ordering = Ordering::measure("SOLUSDCP", &runs);
    assert_eq!(ordering.trades, 106);
    assert_eq!(ordering.images, 248);
    assert_eq!(ordering.through, 106);
    assert_eq!(ordering.unexplained, 0);
    assert_placed_once(&ordering);
}

#[test]
fn division_noise_at_the_touch_is_distinct_from_a_price_difference() {
    let result = measure(&[vec![
        image(0, (10, 1), 58.02, 58.03),
        trade(100, Some((10, 2)), 1, true, 58.03_f64.next_down()),
        trade(110, Some((10, 3)), 2, false, 58.02_f64.next_up()),
        trade(120, Some((10, 4)), 3, true, 58.029_999),
        image(500, (11, 1), 58.02, 58.03),
    ]]);
    assert_eq!((result.through, result.unexplained), (2, 1));
}
