//! The mark check: row checks, mid classes and the limits, on rows and
//! images made here.

use super::archive::MarkRecord;
use super::mark::{
    Class, Header, Image, MarketInput, MarketReport, Options, SegmentRows, check, check_market,
    report_of,
};

const S: i64 = 1_000_000_000;
const MS: i64 = 1_000_000;
/// 22 December 2026 12:00 UTC.
const NOON: i64 = 1_797_940_800 * S;
const SOL_DEFINITION: &str = r#"{"schema_version":1,"instrument":"PHOENIX.SOLUSDCP","venue_symbol":"SOL","asset_id":0,"market_pubkey":"71Si24E4uc3oCaPbPZTozC1ptSNNqygjjebxSmErSsC2","base":"SOL","quote":"USDC","tick_size_quote_lots":100,"base_lot_decimals":2,"quote_lot_decimals":6,"price_tick":"0.01","quantity_step":"0.01"}"#;

fn header(stream: &str, from_s: i64, to_s: i64) -> Header {
    Header {
        path: format!("{stream}/{from_s}"),
        start_ns: NOON + from_s * S,
        stop_ns: Some(NOON + to_s * S),
        stream: Some(stream.to_owned()),
        symbol: Some("SOLUSDCP".to_owned()),
        definition: Some(SOL_DEFINITION.to_owned()),
    }
}

/// A row received `at_ms` after noon, keyed `(slot, 0)`, with this mid.
fn row(at_ms: i64, slot: i64, mid: &str) -> MarkRecord {
    MarkRecord {
        received_ns: NOON + at_ms * MS,
        venue_ns: NOON + at_ms / 1_000 * S,
        slot: Some(slot),
        slot_index: Some(0),
        symbol: "SOL".to_owned(),
        mark_price: "58.12".to_owned(),
        mark_price_ticks: Some(5_812),
        mark_price_slot: Some(slot),
        oracle_price: Some("58.13".to_owned()),
        mid_price: Some(mid.to_owned()),
        open_interest: Some("185079.41".to_owned()),
    }
}

/// An image received `at_ms` after noon, keyed `(slot, 0)`.
fn image(at_ms: i64, slot: i64, bid: f64, ask: f64) -> Image {
    Image {
        slot,
        slot_index: Some(0),
        received_ns: NOON + at_ms * MS,
        top: Some((bid, ask)),
    }
}

/// SOL with one mark segment and one events segment over noon's first 15
/// minutes.
fn market(rows: Vec<MarkRecord>, images: Vec<Image>) -> MarketInput {
    MarketInput {
        market: "SOLUSDCP".to_owned(),
        mark_folder: true,
        events_folder: true,
        mark: vec![SegmentRows {
            header: header("mark", 0, 900),
            rows,
        }],
        events: vec![SegmentRows {
            header: header("events", 0, 900),
            rows: images,
        }],
    }
}

fn run(input: &MarketInput) -> MarketReport {
    check_market(input, &Options::default())
}

/// Rows one a second from 1 s to `seconds`, keyed `(10 s, 0)`, each just
/// after an image of mid 58.11 keyed `(10 s - 1, 0)` received 200 ms before
/// it; `mid` gives each row's mid.
fn steady(seconds: i64, mid: impl Fn(i64) -> &'static str) -> (Vec<MarkRecord>, Vec<Image>) {
    let rows = (1..=seconds)
        .map(|second| row(second * 1_000, second * 10, mid(second)))
        .collect();
    let images = (1..=seconds)
        .map(|second| image(second * 1_000 - 200, second * 10 - 1, 58.10, 58.12))
        .collect();
    (rows, images)
}

fn has(report: &MarketReport, wanted: &str) -> bool {
    report
        .problems
        .iter()
        .any(|problem| problem.contains(wanted))
}

/// The stats frame shows the book's change before the image that carries
/// it: the newest image at the row's key is the old book, the next one,
/// 450 ms later, has the row's mid. Past 1.5 s the same row is unexplained.
#[test]
fn a_leading_mid_is_explained_by_the_next_image() {
    let rows = vec![row(1_500, 102, "58.12"), row(2_500, 104, "58.12")];
    let images = vec![
        image(500, 100, 58.10, 58.12),
        image(1_950, 103, 58.11, 58.13),
    ];
    let report = run(&market(rows.clone(), images));
    assert_eq!(
        (
            report.counts.leads,
            report.counts.equal,
            report.counts.equal_to_next_image
        ),
        (1, 1, 1)
    );
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let example = &report.examples[0];
    assert_eq!(example.class, Class::Leads);
    let newest = example.newest.as_ref().unwrap();
    assert_eq!((newest.slot, newest.mid.as_str()), (100, "58.11"));
    let next = example.next.as_ref().unwrap();
    assert_eq!(
        (next.slot, next.mid.as_str(), next.after_ms),
        (103, "58.12", 450)
    );
    let longest = report.longest_run.unwrap();
    assert_eq!((longest.rows, longest.lasted_ns), (1, S));

    let late = vec![
        image(500, 100, 58.10, 58.12),
        image(3_100, 103, 58.11, 58.13),
    ];
    let report = run(&market(rows, late));
    assert_eq!(report.counts.unexplained, 1);
    assert_eq!(report.counts.equal_to_next_image, 1);
}

/// A mid one float ulp off the half tick, or in exponent form, is the
/// image's mid; one half tick off is not.
#[test]
fn float_noise_is_equal() {
    let images = vec![image(500, 100, 58.10, 58.11)];
    for (mid, class) in [
        ("58.105000000000004", Class::Equal),
        ("58.10499999999999", Class::Equal),
        ("5.8105e1", Class::Equal),
        ("58.105", Class::Equal),
        ("58.11", Class::Unexplained),
        ("58.1", Class::Unexplained),
    ] {
        let report = run(&market(vec![row(1_000, 101, mid)], images.clone()));
        let got = report
            .examples
            .first()
            .map_or(Class::Equal, |example| example.class);
        assert_eq!((mid, got), (mid, class));
        assert_eq!(report.counts.compared(), 1);
    }
}

/// A mid between the mids of the images around the row is a book state no
/// image showed.
#[test]
fn a_mid_between_nearby_images_is_intermediate() {
    let images = vec![
        image(500, 100, 58.09, 58.11),
        image(1_900, 103, 58.13, 58.15),
    ];
    let report = run(&market(vec![row(1_500, 102, "58.12")], images.clone()));
    assert_eq!(report.counts.intermediate, 1);
    let report = run(&market(vec![row(1_500, 102, "58.20")], images));
    assert_eq!(report.counts.unexplained, 1);
}

/// One unexplained row in 200 (0.5%) passes; two (1%) fail.
#[test]
fn unexplained_rows_over_half_a_percent_fail() {
    let (rows, images) = steady(200, |second| if second == 50 { "70" } else { "58.11" });
    let report = run(&market(rows, images));
    assert_eq!(
        (report.counts.unexplained, report.counts.compared()),
        (1, 200)
    );
    assert!(report.problems.is_empty(), "{:?}", report.problems);

    let (rows, images) = steady(200, |second| {
        if second == 50 || second == 150 {
            "70"
        } else {
            "58.11"
        }
    });
    let report = run(&market(rows, images));
    assert_eq!(report.counts.unexplained, 2);
    assert!(has(&report, "2 unexplained rows, 1.000% of 200 compared"));
}

/// Rows `first..=last` lead the book: each row's newest image is the old
/// mid, and an image of the new mid is received 400 ms after the row,
/// keyed after it.
fn leading(seconds: i64, first: i64, last: i64) -> (Vec<MarkRecord>, Vec<Image>) {
    let (rows, mut images) = steady(seconds, move |second| {
        if (first..=last).contains(&second) {
            "58.12"
        } else {
            "58.11"
        }
    });
    images.extend(
        (first..=last).map(|second| image(second * 1_000 + 400, second * 10 + 1, 58.11, 58.13)),
    );
    (rows, images)
}

/// A mid one frame behind the book, as a recorder pairing each row with
/// the previous frame's mid would write, lags: on a book whose mid changes
/// every 5 s, each change's row equals the image received 1.2 s before it
/// and keyed before the newest. One row in five lags, over the limit,
/// while a mid that leads (equal to an image received after the row)
/// passes; neither is unexplained.
#[test]
fn a_mid_equal_only_to_an_older_image_lags_and_fails_over_its_limit() {
    let mid = |second: i64| if (second / 5) % 2 == 0 { 58.11 } else { 58.12 };
    let show = |mid: f64| if mid < 58.115 { "58.11" } else { "58.12" };
    let rows: Vec<MarkRecord> = (1..=60)
        .map(|second| row(second * 1_000, second * 10, show(mid(second - 1))))
        .collect();
    let images: Vec<Image> = (0..=60)
        .map(|second| {
            let mid = mid(second);
            image(
                second * 1_000 - 200,
                second * 10 - 1,
                mid - 0.01,
                mid + 0.01,
            )
        })
        .collect();
    let report = run(&market(rows, images));
    assert_eq!(
        (
            report.counts.lags,
            report.counts.leads,
            report.counts.unexplained
        ),
        (12, 0, 0)
    );
    assert_eq!(report.longest_run.unwrap().rows, 1);
    assert!(
        has(&report, "12 lagging rows, 20.000% of 60 compared"),
        "{:?}",
        report.problems
    );
    assert_eq!(report.examples[0].class, Class::Lags);

    let (rows, images) = leading(60, 10, 10);
    let report = run(&market(rows, images));
    assert_eq!((report.counts.leads, report.counts.lags), (1, 0));
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

/// A run of differing rows lasting 10 s passes; 11 s fails.
#[test]
fn a_mismatch_lasting_over_ten_seconds_fails() {
    let (rows, images) = leading(60, 10, 19);
    let report = run(&market(rows, images));
    assert_eq!(report.counts.leads, 10);
    let longest = report.longest_run.unwrap();
    assert_eq!((longest.rows, longest.lasted_ns), (10, 10 * S));
    assert!(report.problems.is_empty(), "{:?}", report.problems);

    let (rows, images) = leading(60, 10, 20);
    let report = run(&market(rows, images));
    assert_eq!(report.counts.leads, 11);
    assert!(has(
        &report,
        "11 differing rows from 2026-12-22T12:00:10.000Z lasted 11.0 s"
    ));
}

/// A run is timed to its last row when a hole between mark segments (a
/// restart) cuts it, not across the hole.
#[test]
fn a_run_is_cut_at_a_hole_between_mark_segments() {
    let (rows, images) = leading(200, 10, 15);
    let mut input = market(Vec::new(), images);
    let (before, after): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .filter(|row| {
            let second = (row.received_ns - NOON) / S;
            second <= 15 || second >= 110
        })
        .partition(|row| row.received_ns <= NOON + 15 * S);
    input.mark = vec![
        SegmentRows {
            header: header("mark", 0, 16),
            rows: before,
        },
        SegmentRows {
            header: header("mark", 100, 900),
            rows: after,
        },
    ];
    let report = run(&input);
    let longest = report.longest_run.unwrap();
    assert_eq!((longest.rows, longest.lasted_ns), (6, 5 * S));
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

#[test]
fn a_market_only_in_mark_or_only_in_events_fails() {
    let (rows, images) = steady(10, |_| "58.11");
    let mut input = market(rows, images);
    assert!(run(&input).problems.is_empty());
    input.events_folder = false;
    assert!(has(&run(&input), "only in the mark stream"));
    input.events_folder = true;
    input.mark_folder = false;
    assert!(has(&run(&input), "only in the events stream"));
}

/// Rows with no mid or no slot are not compared; a market with none
/// compared fails, and so does a check with none compared at all, or no
/// market.
#[test]
fn nothing_compared_fails() {
    let (mut rows, images) = steady(10, |_| "58.11");
    for (at, row) in rows.iter_mut().enumerate() {
        if at % 2 == 0 {
            row.mid_price = None;
        } else {
            row.slot = None;
        }
    }
    let quiet = market(rows, images.clone());
    let report = run(&quiet);
    assert_eq!((report.counts.no_mid, report.counts.compared()), (10, 0));
    assert_eq!(report.problems, ["no row compared"]);

    let whole = check(std::slice::from_ref(&quiet), &Options::default());
    assert!(
        whole
            .problems
            .contains(&"no row compared in any market".to_owned())
    );

    let (rows, _) = steady(10, |_| "58.11");
    let busy = market(rows, images);
    let whole = check(&[quiet, busy], &Options::default());
    assert!(whole.problems.is_empty());
    assert_eq!(whole.all_problems(), ["SOLUSDCP: no row compared"]);
    assert_eq!(report_of(Vec::new()).problems, ["no market to check"]);
}

/// `markPriceTicks × price_tick` must equal the mark where ticks are set,
/// give or take float noise (a mark Phoenix printed a double off its tick,
/// which the recorder takes as that tick), and a mark on the tick must have
/// them; an off-tick mark without ticks is what the recorder writes.
#[test]
fn an_off_tick_mark_with_ticks_fails_the_row_check() {
    for (mark, ticks, problem) in [
        ("58.12", Some(5_812), None),
        ("5.812e1", Some(5_812), None),
        ("58.125", None, None),
        ("1e400", None, None),
        ("58.120000000000005", Some(5_812), None),
        ("58.119999999999995", Some(5_812), None),
        ("58.120000000000005", None, None),
        (
            "58.1200000000001",
            Some(5_812),
            Some("markPriceTicks × price_tick differs"),
        ),
        (
            "58.125",
            Some(5_812),
            Some("markPriceTicks × price_tick differs"),
        ),
        (
            "58.12",
            Some(5_813),
            Some("markPriceTicks × price_tick differs"),
        ),
        (
            "58.12",
            None,
            Some("no markPriceTicks on a mark on the tick"),
        ),
    ] {
        let (mut rows, images) = steady(3, |_| "58.11");
        rows[1].mark_price = mark.to_owned();
        rows[1].mark_price_ticks = ticks;
        let report = run(&market(rows, images));
        match problem {
            None => assert!(report.problems.is_empty(), "{mark}: {:?}", report.problems),
            Some(problem) => {
                assert!(has(&report, problem), "{mark}: {:?}", report.problems);
                assert!(has(&report, "mark/0 row 1"), "{:?}", report.problems);
            }
        }
    }
}

/// Every other row check, each on its own.
#[test]
fn row_checks_fail_on_order_repeats_names_values_and_empty_segments() {
    type Change = fn(&mut Vec<MarkRecord>);
    let cases: [(Change, &str); 9] = [
        (
            |rows| rows[2].received_ns = rows[1].received_ns - 1,
            "rows out of receive order",
        ),
        (
            |rows| rows[2].slot = rows[1].slot,
            "(slot, slotIndex) not strictly increasing",
        ),
        (
            |rows| rows[2].mark_price_slot = rows[1].mark_price_slot,
            "rows repeating the last row's mark, mark slot and oracle",
        ),
        (
            |rows| rows[1].symbol = "BTC".to_owned(),
            "rows naming \"BTC\"",
        ),
        (
            |rows| rows[1].mid_price = Some("\"58.11\"".to_owned()),
            "malformed midPrice",
        ),
        (
            |rows| rows[1].oracle_price = Some("0".to_owned()),
            "malformed oraclePrice",
        ),
        (
            |rows| rows[1].open_interest = Some("-1".to_owned()),
            "malformed openInterest",
        ),
        (
            |rows| rows[1].mark_price = "NaN".to_owned(),
            "malformed markPrice",
        ),
        (
            |rows| rows.clear(),
            "no rows (every segment opens with a row)",
        ),
    ];
    for (change, problem) in cases {
        let (mut rows, images) = steady(5, |_| "58.11");
        change(&mut rows);
        let report = run(&market(rows, images));
        assert!(has(&report, problem), "{problem}: {:?}", report.problems);
    }
    // A zero open interest is well formed, a null slot index is passed
    // over, and a row may repeat the last one across a segment boundary.
    let (mut rows, images) = steady(4, |_| "58.11");
    rows[1].open_interest = Some("0".to_owned());
    rows[2].slot_index = None;
    rows[3].mark_price_slot = rows[2].mark_price_slot;
    let second = rows.split_off(3);
    let mut input = market(rows, images);
    input.mark[0].header.stop_ns = Some(NOON + 3_500 * MS);
    input.mark.push(SegmentRows {
        header: Header {
            start_ns: NOON + 3_500 * MS,
            ..header("mark", 3, 900)
        },
        rows: second,
    });
    let report = run(&input);
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

/// Each header names its stream and market and carries a readable
/// definition.
#[test]
fn a_wrong_header_fails() {
    type Change = fn(&mut Header);
    let cases: [(Change, &str); 4] = [
        (
            |header| header.stream = Some("funding".to_owned()),
            "header stream Some(\"funding\")",
        ),
        (
            |header| header.symbol = Some("BTCUSDCP".to_owned()),
            "header symbol Some(\"BTCUSDCP\")",
        ),
        (
            |header| header.definition = None,
            "no market_definition header",
        ),
        (
            |header| header.definition = Some("{}".to_owned()),
            "market_definition cannot be read",
        ),
    ];
    for (change, problem) in cases {
        for stream in ["mark", "events"] {
            let (rows, images) = steady(5, |_| "58.11");
            let mut input = market(rows, images);
            match stream {
                "mark" => change(&mut input.mark[0].header),
                _ => change(&mut input.events[0].header),
            }
            let report = run(&input);
            assert!(
                has(&report, problem),
                "{stream} {problem}: {:?}",
                report.problems
            );
        }
    }
}

/// A mark row no events segment covers fails: the book is missing there.
#[test]
fn rows_outside_every_events_segment_fail() {
    let (rows, images) = steady(30, |_| "58.11");
    let mut input = market(rows, images);
    input.events[0].header.stop_ns = Some(NOON + 20 * S);
    let report = run(&input);
    assert_eq!(report.counts.outside_events, 10);
    assert!(has(
        &report,
        "10 mark rows outside every events segment (first at 2026-12-22T12:00:21.000Z)"
    ));
}

/// After a hole between events segments (a restart), an image from before
/// the hole is not the book: the rows before the next image are not
/// compared. Nor does the new run's first image, keyed before the old run's
/// last row, stand for the old run's book.
#[test]
fn an_image_from_before_a_hole_is_no_image_before() {
    let events = |second: Vec<Image>, second_from_ms: i64| {
        vec![
            SegmentRows {
                header: header("events", 0, 50),
                rows: vec![image(5_000, 90, 58.10, 58.12)],
            },
            SegmentRows {
                header: Header {
                    start_ns: NOON + second_from_ms * MS,
                    ..header("events", 60, 900)
                },
                rows: second,
            },
        ]
    };
    let rows = vec![
        row(10_000, 100, "58.11"),
        row(65_000, 300, "58.11"),
        row(71_000, 400, "58.11"),
    ];
    let mut input = market(rows, Vec::new());
    input.events = events(vec![image(70_000, 390, 58.10, 58.12)], 60_000);
    let report = run(&input);
    assert_eq!((report.counts.equal, report.counts.no_image_before), (2, 1));
    assert!(report.problems.is_empty(), "{:?}", report.problems);

    let rows = vec![row(10_000, 100, "58.11"), row(50_000, 200, "58.11")];
    let mut input = market(rows, Vec::new());
    input.events = events(vec![image(50_500, 195, 58.20, 58.22)], 50_300);
    let report = run(&input);
    assert_eq!((report.counts.equal, report.counts.no_image_before), (2, 0));
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

/// One-sided images are passed over; an image level off the tick fails.
#[test]
fn one_sided_images_are_passed_over_and_off_tick_levels_fail() {
    let mut images = vec![image(500, 100, 58.10, 58.12)];
    images.push(Image {
        top: None,
        ..image(900, 101, 0.0, 0.0)
    });
    let report = run(&market(vec![row(1_000, 102, "58.11")], images.clone()));
    assert_eq!((report.counts.equal, report.images), (1, 1));
    assert!(report.problems.is_empty(), "{:?}", report.problems);

    images.push(image(950, 101, 58.105, 58.12));
    let report = run(&market(vec![row(1_000, 102, "58.11")], images));
    assert!(
        has(&report, "image prices off the tick: 1"),
        "{:?}",
        report.problems
    );
}

/// Only rows received inside the window are classified; the row checks
/// cover every row read.
#[test]
fn the_window_bounds_the_rows_compared() {
    let (mut rows, images) = steady(30, |second| if second > 20 { "70" } else { "58.11" });
    rows[25].symbol = "BTC".to_owned();
    let input = market(rows, images);
    let options = Options {
        from_ns: Some(NOON + 5 * S),
        to_ns: Some(NOON + 21 * S),
        ..Options::default()
    };
    let report = check_market(&input, &options);
    assert_eq!((report.rows, report.rows_in_window), (30, 16));
    assert_eq!((report.counts.equal, report.counts.unexplained), (16, 0));
    assert!(has(&report, "rows naming \"BTC\""));
}

/// kBONK's folder is `KBONKUSDCP` and its rows name `kBONK`, as Phoenix
/// spells it: the row check takes the name from each segment's market
/// definition, exactly, so the folder's upper case is another name.
#[test]
fn kbonk_rows_are_checked_against_the_definitions_venue_symbol() {
    let kbonk = |symbol: &str| {
        let (mut rows, images) = steady(5, |_| "58.11");
        for row in &mut rows {
            row.symbol = symbol.to_owned();
            // kBONK's price tick is 0.000001.
            row.mark_price_ticks = Some(58_120_000);
        }
        let mut input = market(rows, images);
        input.market = "KBONKUSDCP".to_owned();
        let headers = input
            .mark
            .iter_mut()
            .map(|segment| &mut segment.header)
            .chain(input.events.iter_mut().map(|segment| &mut segment.header));
        for header in headers {
            header.symbol = Some("KBONKUSDCP".to_owned());
            header.definition = Some(super::archive_tests::KBONK_DEFINITION.to_owned());
        }
        run(&input)
    };
    let report = kbonk("kBONK");
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let report = kbonk("KBONK");
    assert!(
        has(&report, "rows naming \"KBONK\", not \"kBONK\""),
        "{:?}",
        report.problems
    );
}

/// Two recorder runs whose events segments are 300 ms apart (a quick
/// restart): the old run's segment stops at 50 s, the new run's starts at
/// 50.3 s, each with these images. The mark segment covers both.
fn two_runs(rows: Vec<MarkRecord>, old: Vec<Image>, new: Vec<Image>) -> MarketInput {
    let mut input = market(rows, Vec::new());
    input.events = vec![
        SegmentRows {
            header: header("events", 0, 50),
            rows: old,
        },
        SegmentRows {
            header: Header {
                start_ns: NOON + 50_300 * MS,
                ..header("events", 60, 900)
            },
            rows: new,
        },
    ];
    input
}

/// A row of the old run whose newest image differs, and the new run's first
/// image, received 900 ms after it (and keyed a slot before it, as a new
/// run's first image can be), has the row's mid: another run's book does
/// not explain the row, so it is unexplained, not leading. The same image
/// in the row's own run explains it.
#[test]
fn another_runs_later_image_does_not_make_a_row_lead() {
    let rows = vec![row(49_500, 190, "58.12")];
    let old = vec![image(49_000, 185, 58.10, 58.12)];
    let new = vec![image(50_400, 189, 58.11, 58.13)];
    let report = run(&two_runs(rows.clone(), old.clone(), new));
    assert_eq!(
        (report.counts.leads, report.counts.unexplained),
        (0, 1),
        "{report:#?}"
    );

    let mut same = old;
    same.push(image(50_000 - 100, 191, 58.11, 58.13));
    let report = run(&two_runs(rows, same, Vec::new()));
    assert_eq!((report.counts.leads, report.counts.unexplained), (1, 0));
}

/// A row of the new run whose newest image differs, and an image of the old
/// run received 800 ms before it with the row's mid: the old run's book does
/// not make the row lag; it is unexplained. An older image of its own run
/// does.
#[test]
fn another_runs_earlier_image_does_not_make_a_row_lag() {
    let rows = vec![row(50_600, 200, "58.11")];
    let old = vec![image(49_800, 199, 58.10, 58.12)];
    let new = vec![image(50_400, 195, 58.12, 58.14)];
    let report = run(&two_runs(rows.clone(), old, new.clone()));
    assert_eq!(
        (report.counts.lags, report.counts.unexplained),
        (0, 1),
        "{report:#?}"
    );

    let mut own = vec![image(50_350, 194, 58.10, 58.12)];
    own.extend(new);
    let report = run(&two_runs(rows, Vec::new(), own));
    assert_eq!((report.counts.lags, report.counts.unexplained), (1, 0));
}

/// A row of the new run between its own run's image (below) and an image of
/// the old run (above): only its own run's images bound it, so it is
/// unexplained, not intermediate. Two images of its own run around it make
/// it intermediate.
#[test]
fn another_runs_image_does_not_make_a_row_intermediate() {
    let rows = vec![row(50_600, 200, "58.12")];
    let old = vec![image(49_800, 199, 58.13, 58.15)];
    let new = vec![image(50_400, 195, 58.09, 58.11)];
    let report = run(&two_runs(rows.clone(), old, new.clone()));
    assert_eq!(
        (report.counts.intermediate, report.counts.unexplained),
        (0, 1),
        "{report:#?}"
    );

    let mut own = new;
    own.push(image(51_000, 205, 58.13, 58.15));
    let report = run(&two_runs(rows, Vec::new(), own));
    assert_eq!(
        (report.counts.intermediate, report.counts.unexplained),
        (1, 0)
    );
}

/// Just after a restart, a row with no image of its own run at or before its
/// key is not compared (no image before), whatever the old run's images
/// say; once its run's first image shows another mid, the next row, whose
/// mid only the old run's last image (1.5 s before it) shows, is
/// unexplained: the mismatch stays visible.
#[test]
fn a_restart_with_no_image_of_its_own_run_stays_visible() {
    let rows = vec![row(50_500, 200, "58.11"), row(51_500, 210, "58.11")];
    let old = vec![image(50_000, 199, 58.10, 58.12)];
    let new = vec![image(51_000, 205, 58.20, 58.22)];
    let report = run(&two_runs(rows, old, new));
    assert_eq!(
        (
            report.counts.no_image_before,
            report.counts.unexplained,
            report.counts.compared()
        ),
        (1, 1, 1),
        "{report:#?}"
    );
}
