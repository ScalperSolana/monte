//! Reading a recorded Phoenix archive back: the segments of one stream and
//! market, and their rows as typed values.
//!
//! The layout is the recorder's:
//! `<MARKET_DATA_ROOT>/phoenix/<stream>/<SYMBOL>USDCP/YYYY/MM/DD/<start_ns>_<stop_ns>.avro`.
//! A finalized segment is named for its interval; one still open (or left
//! open by a crash and not yet recovered) is `<start_ns>.avro`, and is
//! skipped unless asked for. Each file is decoded with the schema it was
//! written with, and fields added to a schema later read as missing: a
//! funding file from before `chainContinues`, or with a plain `long`
//! `slot`, reads as it was recorded.

use super::funding::hours::{HourRow, RowKind, from_socket};
use crate::avro_files::parse_avro_file_name;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::Reader;
use apache_avro::types::Value;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};

/// A Phoenix market directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    /// `phoenix/events/`: book images and trades.
    Events,
    /// `phoenix/funding/`: the funding counter's rows.
    Funding,
    /// `phoenix/mark/`: mark, oracle, mid and open interest.
    Mark,
}

impl Stream {
    pub fn dir_name(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Funding => "funding",
            Self::Mark => "mark",
        }
    }
}

/// Which segments to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Segments {
    /// Only segments named for their interval.
    Finalized,
    /// Open ones (`<start_ns>.avro`) too.
    All,
}

/// One segment file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub path: PathBuf,
    pub start_ns: i64,
    /// `None` for a segment still open.
    pub stop_ns: Option<i64>,
}

impl Segment {
    pub fn finalized(&self) -> bool {
        self.stop_ns.is_some()
    }

    /// The file's header metadata, such as `stream` and
    /// `market_definition`.
    pub fn header(&self) -> Result<BTreeMap<String, Vec<u8>>> {
        let reader = self.reader()?;
        Ok(reader
            .user_metadata()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }

    /// Validate the stream, source, and listing. Older funding segments
    /// lack the newer precision metadata, but carry the same identity fields.
    pub(super) fn live_listing(&self, stream: Stream, instrument: &str) -> Result<(String, u32)> {
        let path = self.path.display();
        let reader = self.reader()?;
        let header = reader.user_metadata();
        let text = |key: &str| {
            header
                .get(key)
                .map(|bytes| std::str::from_utf8(bytes))
                .transpose()
                .with_context(|| format!("{path}: invalid {key} header"))
        };
        let name = text("stream")?.with_context(|| format!("{path}: no stream header"))?;
        ensure!(
            name == stream.dir_name(),
            "{path}: its stream header is {name:?}, expected {:?}",
            stream.dir_name()
        );
        ensure!(
            text("source")?.is_none_or(|source| source == "live"),
            "{path}: not the live archive"
        );
        let expected = match stream {
            Stream::Funding => "trade.phoenix.funding.v1",
            Stream::Mark => "trade.phoenix.mark.v1",
            Stream::Events => {
                ensure!(
                    !header.contains_key(super::BACKFILL_START_KEY)
                        && !header.contains_key(super::BACKFILL_END_KEY),
                    "{path}: backfill has synthetic receive times"
                );
                "com.phoenix.marketdata.v1"
            }
        };
        let schema = serde_json::to_value(reader.writer_schema())
            .with_context(|| format!("{path}: its schema"))?;
        let namespace = schema["namespace"].as_str().or_else(|| {
            schema["name"]
                .as_str()?
                .rsplit_once('.')
                .map(|(namespace, _)| namespace)
        });
        ensure!(
            namespace == Some(expected),
            "{path}: schema namespace {namespace:?}, expected {expected}"
        );
        let definition = text("market_definition")?
            .with_context(|| format!("{path}: no market_definition header"))?;
        let definition: serde_json::Value = serde_json::from_str(definition)
            .with_context(|| format!("{path}: market_definition is not JSON"))?;
        let named = definition["instrument"].as_str();
        ensure!(
            named == Some(instrument),
            "{path}: its market definition names {named:?}, not {instrument}"
        );
        let symbol = definition["venue_symbol"]
            .as_str()
            .or(text("venue_symbol")?)
            .with_context(|| format!("{path}: missing venue symbol"))?;
        // The symbol can become a /rates path or a saved filename.
        ensure!(
            super::config::safe_symbol(symbol),
            "{path}: invalid venue symbol"
        );
        let canonical =
            monte_venues::phoenix::instrument_id_for(symbol, "USDC").map_err(anyhow::Error::msg)?;
        ensure!(
            canonical == instrument,
            "{path}: venue symbol belongs to another instrument"
        );
        let asset_id = definition["asset_id"]
            .as_u64()
            .and_then(|id| u32::try_from(id).ok())
            .with_context(|| format!("{path}: missing or invalid asset_id"))?;
        Ok((symbol.to_owned(), asset_id))
    }

    /// Every row of the file, each decoded by `decode`. The error names the
    /// file and the row.
    pub fn rows<T>(&self, decode: impl Fn(&Value) -> Result<T>) -> Result<Vec<T>> {
        let mut rows = Vec::new();
        self.each_row(decode, |row| rows.push(row))?;
        Ok(rows)
    }

    /// Each row of the file, decoded by `decode`, handed to `visit` in
    /// file order without holding the others. The error names the file
    /// and the row.
    pub fn each_row<T>(
        &self,
        mut decode: impl FnMut(&Value) -> Result<T>,
        mut visit: impl FnMut(T),
    ) -> Result<()> {
        for (at, value) in self.reader()?.enumerate() {
            let value = value
                .with_context(|| format!("{}: row {at} cannot be read", self.path.display()))?;
            visit(decode(&value).with_context(|| format!("{}: row {at}", self.path.display()))?);
        }
        Ok(())
    }

    fn reader(&self) -> Result<Reader<'static, BufReader<File>>> {
        let file = File::open(&self.path)
            .with_context(|| format!("cannot open {}", self.path.display()))?;
        Reader::new(BufReader::new(file))
            .with_context(|| format!("{} is not an Avro file", self.path.display()))
    }
}

/// A recorded archive, rooted at `MARKET_DATA_ROOT` (the folder holding
/// `phoenix/`).
#[derive(Clone, Debug)]
pub struct Archive {
    root: PathBuf,
}

impl Archive {
    /// The archive under `root`. Fails when `root/phoenix` is not a folder,
    /// naming `root/market_data` when that one has it.
    pub fn open(root: &Path) -> Result<Self> {
        if root.join("phoenix").is_dir() {
            return Ok(Self {
                root: root.to_path_buf(),
            });
        }
        if root.join("market_data/phoenix").is_dir() {
            bail!(
                "{} has no phoenix/ folder; MARKET_DATA_ROOT is probably {}",
                root.display(),
                root.join("market_data").display()
            );
        }
        bail!("{} has no phoenix/ folder", root.display())
    }

    fn stream_dir(&self, stream: Stream) -> PathBuf {
        self.root.join("phoenix").join(stream.dir_name())
    }

    /// The market folders of `stream`, such as `SOLUSDCP`, sorted. None when
    /// the stream's folder is missing.
    pub fn markets(&self, stream: Stream) -> Result<Vec<String>> {
        let dir = self.stream_dir(stream);
        if !dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut markets = Vec::new();
        for entry in std::fs::read_dir(&dir).with_context(|| format!("{}", dir.display()))? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                if let Some(name) = entry.file_name().to_str() {
                    markets.push(name.to_owned());
                }
            }
        }
        markets.sort();
        Ok(markets)
    }

    /// Every market folder of any stream (events, funding or mark), sorted:
    /// a market recorded in one stream and missing from another is then
    /// checked, and fails for what is missing, instead of being passed
    /// over.
    pub fn recorded_markets(&self) -> Result<Vec<String>> {
        let mut markets = std::collections::BTreeSet::new();
        for stream in [Stream::Events, Stream::Funding, Stream::Mark] {
            markets.extend(self.markets(stream)?);
        }
        Ok(markets.into_iter().collect())
    }

    /// The segments of one market's stream, by start (then stop, then
    /// path). Files that are not segments are passed over. None when the
    /// market's folder is missing.
    pub fn segments(&self, stream: Stream, market: &str, which: Segments) -> Result<Vec<Segment>> {
        ensure!(
            !market.is_empty() && market.bytes().all(|b| b.is_ascii_alphanumeric()),
            "invalid Phoenix archive folder"
        );
        let dir = self.stream_dir(stream).join(market);
        let mut files = Vec::new();
        collect_files(&dir, &mut files)?;
        let mut segments: Vec<Segment> = files
            .iter()
            .filter_map(|path| parse_avro_file_name(path))
            .map(|window| Segment {
                path: window.path,
                start_ns: window.start_ns,
                stop_ns: window.stop_ns,
            })
            .filter(|segment| which == Segments::All || segment.finalized())
            .collect();
        segments.sort_by(|left, right| {
            (left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path).cmp(&(
                right.start_ns,
                right.stop_ns.unwrap_or(i64::MAX),
                &right.path,
            ))
        });
        Ok(segments)
    }

    /// Check the headers before combining files. A relisted instrument can
    /// use the same symbol and folder with a different Phoenix asset ID.
    pub(super) fn live_segments(
        &self,
        stream: Stream,
        market: &str,
        which: Segments,
    ) -> Result<Vec<(Segment, String)>> {
        let instrument = format!("PHOENIX.{market}");
        let mut listing = None;
        let mut segments = Vec::new();
        for segment in self.segments(stream, market, which)? {
            let (symbol, asset_id) = segment.live_listing(stream, &instrument)?;
            let expected = *listing.get_or_insert(asset_id);
            ensure!(
                asset_id == expected,
                "{}: {instrument} changed asset_id from {expected} to {asset_id}",
                segment.path.display()
            );
            segments.push((segment, symbol));
        }
        Ok(segments)
    }

    /// One market's funding rows, every segment in order, each file's rows
    /// in the order written (receive order), read across holes in the
    /// files as [`FundingCoverage`] says: what [`super::check::read_hours`]
    /// takes.
    pub fn funding_rows(&self, market: &str, which: Segments) -> Result<Vec<HourRow>> {
        let mut rows = Vec::new();
        let mut coverage = FundingCoverage::default();
        for (segment, _) in self.live_segments(Stream::Funding, market, which)? {
            let mut read = segment.rows(funding_row)?;
            coverage.read(&segment, &mut read);
            rows.extend(read);
        }
        Ok(rows)
    }
}

/// Where a market's funding segments, read in order, stand in the
/// archive's coverage, so rows are never joined across a hole in the files.
///
/// A seed written at a rotation says its chain continues from the socket row
/// before it, which the recorder wrote at the end of the segment before.
/// When a segment does not start where the ones before it stopped (a file
/// is missing, or the one before is still open), the socket row before it
/// in the archive is another one, and equal counters on either side of the
/// hole prove nothing about the settlements inside it. So the first socket
/// row after a hole is read with `chainContinues` false: the change across
/// the hole is a gap's total, and every hour that may have settled inside
/// it is unknown. Segments that touch (each rotation names its file for its
/// window's end, and the next starts there) read as written.
#[derive(Clone, Debug, Default)]
pub struct FundingCoverage {
    /// A segment has been read.
    started: bool,
    /// The latest stop of the segments read; `None` once the latest read is
    /// still open, as its coverage is not known.
    reach: Option<i64>,
    /// A hole was passed and no socket row has come since.
    after_hole: bool,
}

impl FundingCoverage {
    /// Take `segment`'s rows, read after every segment before it in order:
    /// after a hole, its first socket row (or a later segment's, if it has
    /// none) does not continue the chain.
    pub fn read(&mut self, segment: &Segment, rows: &mut [HourRow]) {
        if self.started && self.reach.is_none_or(|reach| segment.start_ns > reach) {
            self.after_hole = true;
        }
        self.started = true;
        self.reach = match (self.reach, segment.stop_ns) {
            (Some(reach), Some(stop)) => Some(reach.max(stop)),
            (_, stop) => stop,
        };
        if self.after_hole {
            if let Some(row) = rows.iter_mut().find(|row| from_socket(row)) {
                row.chain_continues = Some(false);
                self.after_hole = false;
            }
        }
    }
}

/// Every file under `dir`, at any depth. None when `dir` is missing.
fn collect_files(dir: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    if !dir.is_dir() {
        return Ok(());
    }
    for entry in std::fs::read_dir(dir).with_context(|| format!("{}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect_files(&path, files)?;
        } else {
            files.push(path);
        }
    }
    Ok(())
}

/// A record's fields by name.
pub(super) struct Fields<'a>(BTreeMap<&'a str, &'a Value>);

impl<'a> Fields<'a> {
    pub fn of(value: &'a Value) -> Result<Self> {
        match value {
            Value::Record(fields) => Ok(Self(
                fields
                    .iter()
                    .map(|(name, value)| (name.as_str(), value))
                    .collect(),
            )),
            other => bail!("expected a record, got {other:?}"),
        }
    }

    /// The field's value, a union's branch unwrapped; `None` for a missing
    /// field or a null.
    pub fn get(&self, name: &str) -> Option<&'a Value> {
        let mut value = *self.0.get(name)?;
        while let Value::Union(_, inner) = value {
            value = inner;
        }
        (!matches!(value, Value::Null)).then_some(value)
    }

    pub fn long(&self, name: &str) -> Result<Option<i64>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Long(value)) => Ok(Some(*value)),
            Some(Value::Int(value)) => Ok(Some(i64::from(*value))),
            Some(other) => bail!("{name} is not a long: {other:?}"),
        }
    }

    pub fn int(&self, name: &str) -> Result<Option<i32>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Int(value)) => Ok(Some(*value)),
            Some(other) => bail!("{name} is not an int: {other:?}"),
        }
    }

    pub fn boolean(&self, name: &str) -> Result<Option<bool>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Boolean(value)) => Ok(Some(*value)),
            Some(other) => bail!("{name} is not a boolean: {other:?}"),
        }
    }

    pub fn double(&self, name: &str) -> Result<Option<f64>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Double(value)) => Ok(Some(*value)),
            Some(other) => bail!("{name} is not a double: {other:?}"),
        }
    }

    pub fn text(&self, name: &str) -> Result<Option<String>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(other) => bail!("{name} is not a string: {other:?}"),
        }
    }

    /// An enum field's symbol.
    pub fn symbol(&self, name: &str) -> Result<Option<&'a str>> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Enum(_, symbol)) => Ok(Some(symbol.as_str())),
            Some(other) => bail!("{name} is not an enum: {other:?}"),
        }
    }

    pub fn required<T>(name: &str, value: Option<T>) -> Result<T> {
        value.with_context(|| format!("{name} is missing"))
    }
}

/// One `phoenix_funding.avsc` row, as the reading rule takes it.
pub fn funding_row(value: &Value) -> Result<HourRow> {
    let fields = Fields::of(value)?;
    let need_long = |name| Fields::required(name, fields.long(name)?);
    Ok(HourRow {
        kind: match Fields::required("rowKind", fields.symbol("rowKind")?)? {
            "SegmentSeed" => RowKind::SegmentSeed,
            "CumulativeStep" => RowKind::CumulativeStep,
            "IntervalAnchor" => RowKind::IntervalAnchor,
            other => bail!("rowKind {other} is not a row the recorder writes"),
        },
        received_ns: need_long("receivedTimestampNs")?,
        slot: fields.long("slot")?,
        symbol: Fields::required("symbol", fields.text("symbol")?)?,
        counter: need_long("cumulativeFundingQuoteLotsPerBaseLot")?,
        previous: fields.long("previousCumulative")?,
        step: fields.long("stepQuoteLotsPerBaseLot")?,
        funding_start_interval: fields.long("fundingStartIntervalTimestamp")?,
        chain_continues: fields.boolean("chainContinues")?,
        funding_interval_seconds: fields.int("fundingIntervalSeconds")?,
        settlement_mark_price: fields.text("settlementMarkPrice")?,
        settlement_mark_price_ticks: fields.long("settlementMarkPriceTicks")?,
        tick_size: need_long("tickSize")?,
        base_lots_decimals: Fields::required("baseLotsDecimals", fields.int("baseLotsDecimals")?)?,
    })
}

/// One `phoenix_mark.avsc` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkRecord {
    pub received_ns: i64,
    pub venue_ns: i64,
    pub slot: Option<i64>,
    pub slot_index: Option<i32>,
    pub symbol: String,
    /// The exact text Phoenix sent.
    pub mark_price: String,
    pub mark_price_ticks: Option<i64>,
    pub mark_price_slot: Option<i64>,
    pub oracle_price: Option<String>,
    pub mid_price: Option<String>,
    pub open_interest: Option<String>,
}

/// One `phoenix_mark.avsc` row, decoded.
pub fn mark_row(value: &Value) -> Result<MarkRecord> {
    let fields = Fields::of(value)?;
    let need_long = |name| Fields::required(name, fields.long(name)?);
    Ok(MarkRecord {
        received_ns: need_long("receivedTimestampNs")?,
        venue_ns: need_long("venueTimestampNs")?,
        slot: fields.long("slot")?,
        slot_index: fields.int("slotIndex")?,
        symbol: Fields::required("symbol", fields.text("symbol")?)?,
        mark_price: Fields::required("markPrice", fields.text("markPrice")?)?,
        mark_price_ticks: fields.long("markPriceTicks")?,
        mark_price_slot: fields.long("markPriceSlot")?,
        oracle_price: fields.text("oraclePrice")?,
        mid_price: fields.text("midPrice")?,
        open_interest: fields.text("openInterest")?,
    })
}
