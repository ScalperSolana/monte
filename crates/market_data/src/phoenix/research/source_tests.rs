//! Opening the live archive: segments read in order into the same answers
//! as the rows themselves, and the reader refusing what is not this
//! market's live funding stream or is out of receive order.

use super::funding::{FundingReader, ReadOptions};
use super::lookahead_tests::hour_rows;
use super::source::Source;
use crate::phoenix::funding::FundingRow;
use crate::phoenix::funding_test_support::{NS, four_hours};
use crate::phoenix::stream_writer::StreamRow;
use apache_avro::types::Value;
use apache_avro::{Schema, Writer};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(super) const FUNDING_SCHEMA: &str = include_str!("../../../schemas/phoenix_funding.avsc");
pub(super) const MARK_SCHEMA: &str = include_str!("../../../schemas/phoenix_mark.avsc");
const SOL_DEFINITION: &str =
    r#"{"schema_version":1,"instrument":"PHOENIX.SOLUSDCP","venue_symbol":"SOL","asset_id":1}"#;

/// A fresh folder for one test.
pub(super) fn scratch(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("phoenix_research_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// One segment file of `stream` (`funding` or `mark`) for `SOLUSDCP`,
/// written with `schema` and these headers, holding `values`.
pub(super) fn write_segment(
    root: &Path,
    stream: &str,
    window: (i64, Option<i64>),
    schema: &str,
    headers: &[(&str, &str)],
    values: Vec<Value>,
) -> PathBuf {
    write_segment_in(root, "SOLUSDCP", stream, window, schema, headers, values)
}

/// [`write_segment`] for the market folder `folder`.
pub(super) fn write_segment_in(
    root: &Path,
    folder: &str,
    stream: &str,
    window: (i64, Option<i64>),
    schema: &str,
    headers: &[(&str, &str)],
    values: Vec<Value>,
) -> PathBuf {
    let schema = Schema::parse_str(schema).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    for (key, value) in headers {
        writer
            .add_user_metadata((*key).to_owned(), value.as_bytes())
            .unwrap();
    }
    for value in values {
        writer.append(value).unwrap();
    }
    let name = match window {
        (start, Some(stop)) => format!("{start}_{stop}.avro"),
        (start, None) => format!("{start}.avro"),
    };
    let dir = root.join(format!("phoenix/{stream}/{folder}/2026/12/18"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();
    path
}

/// The recorder's own headers for a `stream` segment of SOL.
pub(super) fn live_headers(stream: &'static str) -> Vec<(&'static str, &'static str)> {
    vec![
        ("stream", stream),
        ("exchange", "PHOENIX"),
        ("venue_symbol", "SOL"),
        ("market_definition", SOL_DEFINITION),
    ]
}

/// `rows` written as the recorder writes them: one file per 900 s segment.
fn write_funding(root: &Path, rows: &[FundingRow], headers: &[(&str, &str)]) -> Vec<PathBuf> {
    write_funding_in(root, "SOLUSDCP", rows, headers)
}

/// [`write_funding`] for the market folder `folder`.
fn write_funding_in(
    root: &Path,
    folder: &str,
    rows: &[FundingRow],
    headers: &[(&str, &str)],
) -> Vec<PathBuf> {
    let mut segments: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    for row in rows {
        let start = row.received_ns - row.received_ns.rem_euclid(900 * NS);
        segments.entry(start).or_default().push(row.to_avro());
    }
    segments
        .into_iter()
        .map(|(start, values)| {
            write_segment_in(
                root,
                folder,
                "funding",
                (start, Some(start + 900 * NS)),
                FUNDING_SCHEMA,
                headers,
                values,
            )
        })
        .collect()
}

#[test]
fn the_live_archive_reads_as_its_rows() {
    let root = scratch("live");
    let rows = four_hours();
    let files = write_funding(&root, &rows, &live_headers("funding"));
    assert!(files.len() > 4);
    let opened = FundingReader::open(&root, "SOL", ReadOptions::default()).unwrap();
    let from_rows = FundingReader::from_rows("SOL", hour_rows(&rows), Source::LiveArchive).unwrap();
    assert_eq!(opened.rows(), from_rows.rows());
    assert_eq!(opened.final_view(), from_rows.final_view());
    assert_eq!(opened.source(), &Source::LiveArchive);
    assert_eq!(opened.instrument(), "PHOENIX.SOLUSDCP");
    for name in ["PHOENIX.SOLUSDCP", "SOLUSDCP"] {
        let again = FundingReader::open(&root, name, ReadOptions::default()).unwrap();
        assert_eq!(again.rows(), opened.rows());
    }
    let _ = std::fs::remove_dir_all(&root);
}

fn refused(root: &Path) -> String {
    format!(
        "{:#}",
        FundingReader::open(root, "SOL", ReadOptions::default()).unwrap_err()
    )
}

#[test]
fn the_reader_refuses_mixed_or_disordered_input() {
    let rows = four_hours();
    // A history-labelled segment under the live root.
    let root = scratch("history_header");
    let mut headers = live_headers("funding");
    headers.push(("source", "history"));
    let files = write_funding(&root, &rows[..3], &headers);
    let error = refused(&root);
    assert!(error.contains(&files[0].display().to_string()), "{error}");
    assert!(error.contains("not the live archive"), "{error}");
    // A history import's schema namespace.
    let root = scratch("history_namespace");
    let schema = FUNDING_SCHEMA.replace("trade.phoenix.funding.v1", "trade.phoenix.history.v1");
    let values = rows[..3].iter().map(StreamRow::to_avro).collect();
    let file = write_segment(
        &root,
        "funding",
        (100, Some(200)),
        &schema,
        &live_headers("funding"),
        values,
    );
    let error = refused(&root);
    assert!(error.contains(&file.display().to_string()), "{error}");
    assert!(error.contains("trade.phoenix.history.v1"), "{error}");
    // Another instrument's definition.
    let root = scratch("other_instrument");
    let mut headers = live_headers("funding");
    headers[3] = ("market_definition", r#"{"instrument":"PHOENIX.BTCUSDCP"}"#);
    write_funding(&root, &rows[..3], &headers);
    assert!(refused(&root).contains("names Some(\"PHOENIX.BTCUSDCP\"), not PHOENIX.SOLUSDCP"));
    // Another stream's segment in the funding folder.
    let root = scratch("other_stream");
    write_funding(&root, &rows[..3], &live_headers("mark"));
    assert!(refused(&root).contains("stream header is \"mark\""));
    // Rows out of receive order across segments: a later file's row before
    // an earlier one's.
    let root = scratch("disordered");
    let mut late = rows[0].clone();
    late.received_ns = rows[2].received_ns + 1;
    let early = rows[1].clone();
    let headers = live_headers("funding");
    write_segment(
        &root,
        "funding",
        (100, Some(200)),
        FUNDING_SCHEMA,
        &headers,
        vec![late.to_avro()],
    );
    let second = write_segment(
        &root,
        "funding",
        (200, Some(300)),
        FUNDING_SCHEMA,
        &headers,
        vec![early.to_avro()],
    );
    let error = refused(&root);
    assert!(
        error.contains(&format!("{}: row 0", second.display())),
        "{error}"
    );
    assert!(error.contains("out of receive order"), "{error}");
    // Rows of another symbol, and rows out of order handed in directly.
    let mut btc = hour_rows(&rows[..2]);
    btc[1].symbol = "BTC".to_owned();
    let error = FundingReader::from_rows("SOL", btc, Source::Synthetic).unwrap_err();
    assert!(format!("{error}").contains("row 1 is BTC's"), "{error}");
    let mut backwards = hour_rows(&rows[..2]);
    backwards.reverse();
    let error = FundingReader::from_rows("SOL", backwards, Source::Synthetic).unwrap_err();
    assert!(format!("{error}").contains("row 1 was received"), "{error}");
    for name in [
        "history_header",
        "history_namespace",
        "other_instrument",
        "other_stream",
        "disordered",
    ] {
        let _ = std::fs::remove_dir_all(scratch(name));
    }
}

/// Every source carries its own label, so live, historical and synthetic
/// rows are never shown as one.
#[test]
fn each_source_has_its_label() {
    let history = Source::History {
        dataset_revision: 1,
        sha256: "00".to_owned(),
    };
    let labels: Vec<_> = [Source::LiveArchive, history, Source::Synthetic]
        .iter()
        .map(|source| (source.label(), source.name()))
        .collect();
    assert_eq!(
        labels,
        [
            ("live", "live_archive"),
            ("historical", "history"),
            ("synthetic", "synthetic")
        ]
    );
}

const KBONK_DEFINITION: &str = r#"{"schema_version":1,"instrument":"PHOENIX.KBONKUSDCP","venue_symbol":"kBONK","asset_id":87}"#;

/// The recorder's own headers for a `stream` segment of kBONK, whose folder
/// is `KBONKUSDCP`.
pub(super) fn kbonk_headers(stream: &'static str) -> Vec<(&'static str, &'static str)> {
    vec![
        ("stream", stream),
        ("exchange", "PHOENIX"),
        ("venue_symbol", "kBONK"),
        ("market_definition", KBONK_DEFINITION),
    ]
}

/// kBONK's rows name it as Phoenix spells it, under the folder
/// `KBONKUSDCP`: the reader opens it by its symbol, folder or instrument,
/// takes the rows' name from the segments' definition, and refuses a row
/// spelled otherwise.
#[test]
fn a_kbonk_market_opens_by_any_of_its_names() {
    let root = scratch("kbonk");
    let rows: Vec<FundingRow> = four_hours()
        .into_iter()
        .map(|mut row| {
            row.symbol = "kBONK".to_owned();
            row
        })
        .collect();
    write_funding_in(&root, "KBONKUSDCP", &rows, &kbonk_headers("funding"));
    let from_rows =
        FundingReader::from_rows("kBONK", hour_rows(&rows), Source::LiveArchive).unwrap();
    assert_eq!(from_rows.instrument(), "PHOENIX.KBONKUSDCP");
    for name in ["kBONK", "KBONKUSDCP", "PHOENIX.KBONKUSDCP"] {
        let opened = FundingReader::open(&root, name, ReadOptions::default())
            .unwrap_or_else(|error| panic!("{name}: {error:#}"));
        assert_eq!(opened.instrument(), "PHOENIX.KBONKUSDCP", "{name}");
        assert_eq!(opened.rows(), from_rows.rows(), "{name}");
        assert_eq!(opened.final_view(), from_rows.final_view(), "{name}");
    }
    let spelled_upper = scratch("kbonk_upper");
    let mut upper = rows[..3].to_vec();
    upper[1].symbol = "KBONK".to_owned();
    write_funding_in(
        &spelled_upper,
        "KBONKUSDCP",
        &upper,
        &kbonk_headers("funding"),
    );
    let error = format!(
        "{:#}",
        FundingReader::open(&spelled_upper, "kBONK", ReadOptions::default()).unwrap_err()
    );
    assert!(error.contains("row 1 is KBONK's, not kBONK's"), "{error}");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&spelled_upper);
}

/// A relisting can use the same folder. Neither the research reader nor
/// the settlement comparison can chain two listings' funding counters.
#[test]
fn a_relisting_cannot_extend_a_funding_series() {
    use crate::phoenix::archive::{Archive, Segments};
    use crate::phoenix::check::funding::MarketRows;

    let root = scratch("relisted");
    let rows = four_hours();
    let mut headers = live_headers("funding");
    write_segment(
        &root,
        "funding",
        (100, Some(200)),
        FUNDING_SCHEMA,
        &headers,
        vec![rows[0].to_avro()],
    );
    headers[3] = (
        "market_definition",
        r#"{"instrument":"PHOENIX.SOLUSDCP","venue_symbol":"SOL","asset_id":2}"#,
    );
    write_segment(
        &root,
        "funding",
        (200, Some(300)),
        FUNDING_SCHEMA,
        &headers,
        vec![rows[1].to_avro()],
    );
    assert!(refused(&root).contains("changed asset_id from 1 to 2"));
    let archive = Archive::open(&root).unwrap();
    let error = MarketRows::from_archive(&archive, "SOLUSDCP", Segments::Finalized).unwrap_err();
    assert!(error.to_string().contains("changed asset_id from 1 to 2"));
    let _ = std::fs::remove_dir_all(&root);
}

/// The folder and venue spelling must agree before a venue symbol can
/// be used in requests, CSV output or filenames.
#[test]
fn reject_a_misdirected_venue_symbol() {
    let root = scratch("misdirected");
    let mut headers = live_headers("funding");
    headers[3] = (
        "market_definition",
        r#"{"instrument":"PHOENIX.SOLUSDCP","venue_symbol":"BTC","asset_id":1}"#,
    );
    write_funding(&root, &four_hours()[..3], &headers);
    assert!(refused(&root).contains("venue symbol belongs to another instrument"));
    let _ = std::fs::remove_dir_all(&root);
}
