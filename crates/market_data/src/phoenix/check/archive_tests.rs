//! The archive reader, on recorded files and on files written here.

use super::archive::{Archive, MarkRecord, Segments, Stream, funding_row, mark_row};
use super::{HourRow, RowKind};
use crate::phoenix::funding_tests::row_from_avro;
use crate::phoenix::mark::MarkRow;
use crate::phoenix::stream_writer::StreamRow;
use apache_avro::{Reader, Schema, Writer};
use std::path::{Path, PathBuf};

const ORCA_SEGMENT_1900: &[u8] =
    include_bytes!("../../../../../tests/fixtures/phoenix/funding/orca-1900-segment.avro");
const FUNDING_SCHEMA: &str = include_str!("../../../schemas/phoenix_funding.avsc");
const MARK_SCHEMA: &str = include_str!("../../../schemas/phoenix_mark.avsc");
/// A fresh folder for one test.
fn scratch(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("phoenix_check_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn put(root: &Path, relative: &str, bytes: &[u8]) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// ORCA's 19:00 segment of 18 December was written before `chainContinues`
/// existed and while `slot` was a plain `long`: the archive reader reads it
/// as the recorder's own decoder (with today's schema) does.
#[test]
fn an_older_funding_segment_reads_as_the_recorder_wrote_it() {
    let root = scratch("older_funding");
    put(
        &root,
        "phoenix/funding/ORCAUSDCP/2026/12/18/1797620100000000000_1797621000000000000.avro",
        ORCA_SEGMENT_1900,
    );
    let archive = Archive::open(&root).unwrap();
    assert_eq!(archive.markets(Stream::Funding).unwrap(), ["ORCAUSDCP"]);
    let rows = archive
        .funding_rows("ORCAUSDCP", Segments::Finalized)
        .unwrap();
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let expected: Vec<HourRow> = Reader::with_schema(&schema, ORCA_SEGMENT_1900)
        .unwrap()
        .map(|value| HourRow::from(&row_from_avro(&value.unwrap())))
        .collect();
    assert_eq!(rows, expected);
    let kinds: Vec<_> = rows.iter().map(|row| (row.kind, row.counter)).collect();
    assert_eq!(
        kinds,
        [
            (RowKind::SegmentSeed, -11_012),
            (RowKind::CumulativeStep, -11_020),
            (RowKind::IntervalAnchor, -11_020),
        ]
    );
    assert!(rows.iter().all(|row| row.chain_continues.is_none()));
    assert_eq!(rows[1].step, Some(-8));
    assert_eq!(rows[1].settlement_mark_price.as_deref(), Some("1.0016"));
    assert_eq!((rows[1].tick_size, rows[1].base_lots_decimals), (10, 1));
    assert_eq!(rows[2].funding_start_interval, Some(1_797_620_400));
    let _ = std::fs::remove_dir_all(&root);
}

/// Segments come in start order across day folders; an open one
/// (`<start>.avro`) only when asked for, and files that are not segments
/// never.
#[test]
fn open_segments_are_read_only_when_asked_for() {
    let root = scratch("segments");
    let market = "phoenix/mark/SOLUSDCP/2026/12";
    put(&root, &format!("{market}/22/300_400.avro"), b"");
    put(&root, &format!("{market}/21/100_200.avro"), b"");
    put(&root, &format!("{market}/22/500.avro"), b"");
    put(&root, &format!("{market}/22/notes.txt"), b"");
    put(&root, &format!("{market}/22/.200_300.avro.tmp"), b"");
    let archive = Archive::open(&root).unwrap();
    let windows = |which| {
        archive
            .segments(Stream::Mark, "SOLUSDCP", which)
            .unwrap()
            .iter()
            .map(|segment| (segment.start_ns, segment.stop_ns))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        windows(Segments::Finalized),
        [(100, Some(200)), (300, Some(400))]
    );
    assert_eq!(
        windows(Segments::All),
        [(100, Some(200)), (300, Some(400)), (500, None)]
    );
    assert!(
        archive
            .segments(Stream::Mark, "BTCUSDCP", Segments::All)
            .unwrap()
            .is_empty()
    );
    assert!(archive.markets(Stream::Funding).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&root);
}

/// A root one level above `MARKET_DATA_ROOT` is refused, naming the folder
/// meant.
#[test]
fn a_root_one_level_up_names_the_market_data_folder() {
    let root = scratch("one_up");
    std::fs::create_dir_all(root.join("market_data/phoenix")).unwrap();
    let error = Archive::open(&root).unwrap_err().to_string();
    assert!(
        error.contains(&root.join("market_data").display().to_string()),
        "{error}"
    );
    assert!(Archive::open(&root.join("market_data")).is_ok());
    assert!(Archive::open(&root.join("nowhere")).is_err());
    let _ = std::fs::remove_dir_all(&root);
}

/// A market with events and mark folders and no funding folder is one of
/// the archive's markets, and the funding check fails it for having no
/// funding rows instead of passing over it.
#[test]
fn a_market_missing_from_one_stream_is_still_a_recorded_market() {
    use super::funding::{MarketRows, Options, Overview, check};
    let root = scratch("recorded_markets");
    for folder in [
        "phoenix/events/HYPEUSDCP",
        "phoenix/mark/HYPEUSDCP",
        "phoenix/funding/SOLUSDCP",
        "phoenix/events/SOLUSDCP",
    ] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
    }
    let archive = Archive::open(&root).unwrap();
    assert_eq!(archive.markets(Stream::Funding).unwrap(), ["SOLUSDCP"]);
    assert_eq!(
        archive.recorded_markets().unwrap(),
        ["HYPEUSDCP", "SOLUSDCP"]
    );
    let hype = MarketRows::from_archive(&archive, "HYPEUSDCP", Segments::Finalized).unwrap();
    let report = check(
        &[hype],
        &Overview::default(),
        &Default::default(),
        &Options::default(),
    );
    assert!(
        report
            .all_problems()
            .contains(&"HYPE: no funding rows".to_owned()),
        "{:?}",
        report.all_problems()
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn sol_mark(received_ns: i64, mark: &str, mid: Option<&str>) -> MarkRow {
    MarkRow {
        received_ns,
        venue_ns: received_ns / 1_000_000_000 * 1_000_000_000,
        slot: Some(484_503_675),
        slot_index: Some(250),
        symbol: "SOL".to_owned(),
        mark_price: mark.to_owned(),
        mark_price_ticks: Some(5_678),
        mark_price_slot: Some(484_503_670),
        oracle_price: Some("56.775".to_owned()),
        mid_price: mid.map(str::to_owned),
        open_interest: None,
    }
}

/// Mark rows the recorder's own row type writes read back field for field,
/// with the file's header.
#[test]
fn mark_rows_read_back_field_for_field() {
    let root = scratch("mark_rows");
    let schema = Schema::parse_str(MARK_SCHEMA).unwrap();
    let written = [
        sol_mark(1_797_930_000_100_000_000, "56.78", Some("56.785")),
        sol_mark(1_797_930_001_100_000_000, "56.79", None),
    ];
    let mut writer = Writer::new(&schema, Vec::new());
    writer
        .add_user_metadata("stream".to_owned(), b"mark")
        .unwrap();
    for row in &written {
        writer.append(row.to_avro()).unwrap();
    }
    put(
        &root,
        "phoenix/mark/SOLUSDCP/2026/12/22/100_200.avro",
        &writer.into_inner().unwrap(),
    );
    let archive = Archive::open(&root).unwrap();
    let segments = archive
        .segments(Stream::Mark, "SOLUSDCP", Segments::Finalized)
        .unwrap();
    assert_eq!(segments[0].header().unwrap()["stream"], b"mark");
    let back = segments[0].rows(mark_row).unwrap();
    let expected: Vec<MarkRecord> = written
        .iter()
        .map(|row| MarkRecord {
            received_ns: row.received_ns,
            venue_ns: row.venue_ns,
            slot: row.slot,
            slot_index: row.slot_index,
            symbol: row.symbol.clone(),
            mark_price: row.mark_price.clone(),
            mark_price_ticks: row.mark_price_ticks,
            mark_price_slot: row.mark_price_slot,
            oracle_price: row.oracle_price.clone(),
            mid_price: row.mid_price.clone(),
            open_interest: row.open_interest.clone(),
        })
        .collect();
    assert_eq!(back, expected);
    // A mark file is not a funding file: the error names the file and row.
    let error = format!("{:#}", segments[0].rows(funding_row).unwrap_err());
    assert!(error.contains("100_200.avro: row 0"), "{error}");
    let _ = std::fs::remove_dir_all(&root);
}

/// kBONK's market definition in the live segment header.
pub(super) const KBONK_DEFINITION: &str = r#"{"schema_version":1,"instrument":"PHOENIX.KBONKUSDCP","venue_symbol":"kBONK","asset_id":87,"market_pubkey":"3buzmSTXNBCqkheACHT1epmxNYP3GwMKCFEZiXLwbNrk","base":"kBONK","quote":"USDC","tick_size_quote_lots":100,"base_lot_decimals":-2,"quote_lot_decimals":6,"price_tick":"0.000001","quantity_step":"100"}"#;

/// `rows` of the market `folder` (`venue_symbol` as Phoenix spells it)
/// written as the recorder writes them: one funding file per 900 s segment,
/// with the recorder's headers.
fn write_funding(
    root: &Path,
    folder: &str,
    venue_symbol: &str,
    definition: &str,
    rows: &[crate::phoenix::funding::FundingRow],
) {
    use std::collections::BTreeMap;
    const NS: i64 = 1_000_000_000;
    let schema = Schema::parse_str(FUNDING_SCHEMA).unwrap();
    let mut segments: BTreeMap<i64, Vec<_>> = BTreeMap::new();
    for row in rows {
        let start = row.received_ns - row.received_ns.rem_euclid(900 * NS);
        segments.entry(start).or_default().push(row.to_avro());
    }
    for (start, values) in segments {
        let mut writer = Writer::new(&schema, Vec::new());
        for (key, value) in [
            ("exchange", "PHOENIX"),
            ("stream", "funding"),
            ("symbol", folder),
            ("venue_symbol", venue_symbol),
            ("market_definition", definition),
        ] {
            writer
                .add_user_metadata(key.to_owned(), value.as_bytes())
                .unwrap();
        }
        for value in values {
            writer.append(value).unwrap();
        }
        put(
            root,
            &format!(
                "phoenix/funding/{folder}/2026/12/18/{start}_{}.avro",
                start + 900 * NS
            ),
            &writer.into_inner().unwrap(),
        );
    }
}

/// The same four recorded hours as SOL's under kBONK's folder `KBONKUSDCP`,
/// each row naming `kBONK` as Phoenix spells it.
fn kbonk_beside_sol(name: &str) -> PathBuf {
    use crate::phoenix::funding_test_support::four_hours;
    let root = scratch(name);
    let sol = four_hours();
    let kbonk: Vec<_> = sol
        .iter()
        .cloned()
        .map(|mut row| {
            row.symbol = "kBONK".to_owned();
            row
        })
        .collect();
    let sol_definition =
        r#"{"schema_version":1,"instrument":"PHOENIX.SOLUSDCP","venue_symbol":"SOL","asset_id":1}"#;
    write_funding(&root, "SOLUSDCP", "SOL", sol_definition, &sol);
    write_funding(&root, "KBONKUSDCP", "kBONK", KBONK_DEFINITION, &kbonk);
    root
}

/// Phoenix's settled 09:00 (+7), 10:00 (+4) and 11:00 (zero) of the four
/// hours, for each of `symbols`.
fn settled_four_hours(symbols: &[&str]) -> super::funding::Overview {
    use super::funding::{Overview, SettledHour};
    use crate::phoenix::funding_test_support::NINE;
    let points = [
        (NINE, "0.000700000000"),
        (NINE + 3_600, "0.000400000000"),
        (NINE + 7_200, "0"),
    ];
    let mut overview = Overview::default();
    for symbol in symbols {
        overview.markets.insert(
            (*symbol).to_owned(),
            points
                .iter()
                .map(|(timestamp, amount)| SettledHour {
                    timestamp: *timestamp,
                    amount: (*amount).to_owned(),
                    mark: "55.390000000000".to_owned(),
                })
                .collect(),
        );
    }
    overview
}

/// kBONK's folder is `KBONKUSDCP`, but Phoenix spells the market `kBONK`
/// in its rows and its overview: read from the archive, it is checked by
/// that spelling, from its segments' definition, exactly as SOL is.
#[test]
fn a_kbonk_market_is_checked_by_its_venue_symbol() {
    use super::funding::{MarketRows, Options, check};
    let root = kbonk_beside_sol("kbonk_funding");
    let archive = Archive::open(&root).unwrap();
    let markets: Vec<MarketRows> = archive
        .recorded_markets()
        .unwrap()
        .iter()
        .map(|market| MarketRows::from_archive(&archive, market, Segments::Finalized).unwrap())
        .collect();
    let overview = settled_four_hours(&["SOL", "kBONK"]);
    let report = check(
        &markets,
        &overview,
        &Default::default(),
        &Options::default(),
    );
    let [kbonk, sol] = report.markets.as_slice() else {
        panic!("{:?}", report.markets);
    };
    assert_eq!(
        (kbonk.market.as_str(), kbonk.symbol.as_str()),
        ("KBONKUSDCP", "kBONK")
    );
    assert_eq!(sol.symbol, "SOL");
    assert!(sol.counts.compared > 0, "{:?}", sol.counts);
    assert_eq!(kbonk.counts, sol.counts);
    assert_eq!(kbonk.problems, sol.problems);
    assert!(report.passed(), "{:?}", report.all_problems());
    let _ = std::fs::remove_dir_all(&root);
}

/// The overview is matched by the exact symbol: a point under `KBONK` is
/// not kBONK's, so kBONK is missing from it and nothing is compared.
#[test]
fn a_kbonk_market_is_not_matched_to_an_upper_case_overview_symbol() {
    use super::funding::{MarketRows, Options, check};
    let root = kbonk_beside_sol("kbonk_overview_case");
    let archive = Archive::open(&root).unwrap();
    let kbonk = MarketRows::from_archive(&archive, "KBONKUSDCP", Segments::Finalized).unwrap();
    let overview = settled_four_hours(&["KBONK"]);
    let report = check(
        &[kbonk],
        &overview,
        &Default::default(),
        &Options::default(),
    );
    assert_eq!(report.markets[0].counts.compared, 0);
    assert!(
        report
            .all_problems()
            .contains(&"kBONK: missing from the overview".to_owned()),
        "{:?}",
        report.all_problems()
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// `--markets` names a market by its Phoenix symbol or its folder; the
/// folder follows the instrument naming rule, so `kBONK` is `KBONKUSDCP`.
#[test]
fn a_kbonk_symbol_names_its_upper_case_folder() {
    use super::funding::market_dir_of;
    for name in ["kBONK", "KBONKUSDCP", "kBONKUSDCP"] {
        assert_eq!(market_dir_of(name), "KBONKUSDCP", "{name}");
    }
    for name in ["SOL", "SOLUSDCP"] {
        assert_eq!(market_dir_of(name), "SOLUSDCP", "{name}");
    }
}

/// A market whose segments spell it two ways (`kBONK`, then `KBONK`) fails,
/// naming both: which spelling Phoenix uses cannot be told from the rows.
#[test]
fn a_market_whose_segments_spell_it_two_ways_fails() {
    use super::funding::{MarketRows, Options, check};
    use crate::phoenix::funding_test_support::{NINE, four_hours};
    let root = scratch("kbonk_two_spellings");
    let (before, after): (Vec<_>, Vec<_>) = four_hours()
        .into_iter()
        .map(|mut row| {
            row.symbol = "kBONK".to_owned();
            row
        })
        .partition(|row| row.received_ns < NINE * 1_000_000_000);
    write_funding(&root, "KBONKUSDCP", "kBONK", KBONK_DEFINITION, &before);
    let upper =
        KBONK_DEFINITION.replace("\"venue_symbol\":\"kBONK\"", "\"venue_symbol\":\"KBONK\"");
    write_funding(&root, "KBONKUSDCP", "KBONK", &upper, &after);
    let archive = Archive::open(&root).unwrap();
    let kbonk = MarketRows::from_archive(&archive, "KBONKUSDCP", Segments::Finalized).unwrap();
    assert_eq!(kbonk.venue_symbols, ["kBONK", "KBONK"]);
    let overview = settled_four_hours(&["kBONK"]);
    let report = check(
        &[kbonk],
        &overview,
        &Default::default(),
        &Options::default(),
    );
    assert!(
        report
            .all_problems()
            .contains(&"kBONK: the segments of KBONKUSDCP name it kBONK and KBONK".to_owned()),
        "{:?}",
        report.all_problems()
    );
    let _ = std::fs::remove_dir_all(&root);
}
