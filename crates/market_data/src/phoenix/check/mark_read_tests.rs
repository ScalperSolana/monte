//! The mark check read from an archive: the recorded SOL events of 22
//! December 2026 and a mark segment written here by the recorder's own row
//! type, a row at every fifth image's key and receive time with that
//! image's mid.

use super::archive::{Archive, Segments, Stream};
use super::mark::{Image, Options, check_market, report_of};
use super::mark_read::{for_each_market, image_row};
use crate::phoenix::mark::MarkRow;
use crate::phoenix::stream_writer::StreamRow;
use apache_avro::{Schema, Writer};
use std::path::{Path, PathBuf};

pub(super) const MARK_SCHEMA: &str = include_str!("../../../schemas/phoenix_mark.avsc");
/// Monte’s live SOL fixture.
pub(super) const SOL_EVENTS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/market_data/phoenix/events/SOLUSDCP/2026/12/22/1797910200263875000_1797910380250690000.avro"
);
pub(super) const DAY: &str = "2026/12/22";
pub(super) const SEGMENT: &str = "1797910200263875000_1797910380250690000.avro";

pub(super) fn scratch(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("phoenix_mark_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// The recorded SOL images with both sides, and the segment's market
/// definition header.
pub(super) fn recorded_images(root: &Path) -> (Vec<Image>, Vec<u8>) {
    let archive = Archive::open(root).unwrap();
    let segment = &archive
        .segments(Stream::Events, "SOLUSDCP", Segments::Finalized)
        .unwrap()[0];
    let definition = segment.header().unwrap()["market_definition"].clone();
    let images = segment
        .rows(image_row)
        .unwrap()
        .into_iter()
        .flatten()
        .filter(|image| image.top.is_some())
        .collect();
    (images, definition)
}

/// A mark row at the image's key and receive time, with its mid.
pub(super) fn row_at(image: &Image) -> MarkRow {
    let (bid, ask) = image.top.unwrap();
    let ticks = (bid * 100.0).round() as i64;
    MarkRow {
        received_ns: image.received_ns,
        venue_ns: image.received_ns / 1_000_000_000 * 1_000_000_000,
        slot: Some(image.slot),
        slot_index: image.slot_index,
        symbol: "SOL".to_owned(),
        mark_price: format!("{}.{:02}", ticks / 100, ticks % 100),
        mark_price_ticks: Some(ticks),
        mark_price_slot: Some(image.slot),
        oracle_price: Some("125.5".to_owned()),
        mid_price: Some(((bid + ask) / 2.0).to_string()),
        open_interest: Some("185079.41".to_owned()),
    }
}

/// An Avro segment at `root/relative` with the recorder's header and these
/// rows.
pub(super) fn write_segment(
    root: &Path,
    relative: &str,
    schema: &str,
    stream: &str,
    definition: &[u8],
    rows: impl IntoIterator<Item = apache_avro::types::Value>,
) {
    let schema = Schema::parse_str(schema).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    for (key, value) in [
        ("exchange", b"PHOENIX".as_slice()),
        ("stream", stream.as_bytes()),
        ("symbol", b"SOLUSDCP".as_slice()),
        ("market_definition", definition),
    ] {
        writer.add_user_metadata(key.to_owned(), value).unwrap();
    }
    for row in rows {
        writer.append(row).unwrap();
    }
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, writer.into_inner().unwrap()).unwrap();
}

/// A root holding the recorded SOL events segment, and a mark segment over
/// the same window with a row at every fifth image; returns the mark rows
/// written.
fn recorded_root(name: &str) -> (PathBuf, usize) {
    let root = scratch(name);
    let events = root.join(format!("phoenix/events/SOLUSDCP/{DAY}"));
    std::fs::create_dir_all(&events).unwrap();
    std::fs::copy(SOL_EVENTS, events.join(SEGMENT)).unwrap();
    let (images, definition) = recorded_images(&root);
    let rows: Vec<MarkRow> = images
        .iter()
        .step_by(5)
        .scan(0, |last, image| {
            let mut row = row_at(image);
            let next = image.slot > *last;
            *last = (*last).max(image.slot);
            row.mark_price_slot = Some(image.slot);
            Some(next.then_some(row))
        })
        .flatten()
        .collect();
    write_segment(
        &root,
        &format!("phoenix/mark/SOLUSDCP/{DAY}/{SEGMENT}"),
        MARK_SCHEMA,
        "mark",
        &definition,
        rows.iter().map(MarkRow::to_avro),
    );
    (root, rows.len())
}

fn check_root(root: &Path, markets: Option<&[String]>) -> super::mark::Report {
    check_window(root, markets, Options::default())
}

pub(super) fn check_window(
    root: &Path,
    markets: Option<&[String]>,
    options: Options,
) -> super::mark::Report {
    let archive = Archive::open(root).unwrap();
    report_of(
        for_each_market(&archive, markets, Segments::Finalized, &options, |input| {
            check_market(&input, &options)
        })
        .unwrap(),
    )
}

/// The recorded book and mark rows made from it pass, every row equal; the
/// same mark rows with the book's segment taken away fail; a market with
/// neither stream fails.
#[test]
fn a_recorded_book_and_its_mark_rows_pass_and_a_missing_book_fails() {
    let (root, written) = recorded_root("recorded");
    let report = check_root(&root, None);
    assert!(report.passed(), "{:?}", report.all_problems());
    let sol = &report.markets[0];
    assert_eq!(sol.market, "SOLUSDCP");
    assert!(written > 40, "{written} rows");
    assert_eq!(
        (sol.counts.compared(), sol.counts.equal),
        (written, written)
    );
    assert_eq!((sol.mark_files, sol.events_files), (1, 1));

    let report = check_root(&root, Some(&["SOLUSDCP".to_owned(), "BTCUSDCP".to_owned()]));
    assert_eq!(
        report.all_problems(),
        [
            "BTCUSDCP: only in the mark stream: no events folder",
            "BTCUSDCP: only in the events stream: no mark folder",
            "BTCUSDCP: no row compared",
        ]
    );

    std::fs::remove_file(root.join(format!("phoenix/events/SOLUSDCP/{DAY}/{SEGMENT}"))).unwrap();
    let report = check_root(&root, None);
    let problems = report.all_problems();
    assert!(
        problems.iter().any(|problem| problem
            .contains(&format!("{written} mark rows outside every events segment"))),
        "{problems:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
