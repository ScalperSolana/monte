//! Reading what the mark check takes from an archive: each market's mark
//! segments that touch the window, whole, and the events segments around
//! the rows read, as the top of each image only. One file is decoded at a
//! time and no book is kept, so a day of a busy market fits in a few tens
//! of MB.

use super::archive::{Archive, Fields, Segment, Segments, Stream, mark_row};
use super::mark::{Header, Image, MarketInput, NEAR_NS, Options, SegmentRows};
use anyhow::{Result, bail};
use apache_avro::types::Value;
use std::collections::BTreeSet;

/// How far before a market's first row in the window its events segments
/// are read: replay's 15-minute lookback and a minute more, so a quiet
/// book's last image before the window is there.
pub const EVENTS_LOOKBACK_NS: i64 = 16 * 60 * 1_000_000_000;

fn header(segment: &Segment) -> Result<Header> {
    let metadata = segment.header()?;
    let text = |key: &str| {
        metadata
            .get(key)
            .map(|value| String::from_utf8_lossy(value).into_owned())
    };
    Ok(Header {
        path: segment.path.display().to_string(),
        start_ns: segment.start_ns,
        stop_ns: segment.stop_ns,
        stream: text("stream"),
        symbol: text("symbol"),
        definition: text("market_definition"),
    })
}

/// A `phoenix_market_event.avsc` row's image top; `None` for a trade.
pub fn image_row(value: &Value) -> Result<Option<Image>> {
    let fields = Fields::of(value)?;
    match Fields::required("eventType", fields.symbol("eventType")?)? {
        "Snapshot" => {}
        "Trade" => return Ok(None),
        other => bail!("eventType {other} is not one the recorder writes"),
    }
    let payload = Fields::of(Fields::required("payload", fields.get("payload"))?)?;
    let best = |name: &str| -> Result<Option<f64>> {
        let Some(Value::Array(levels)) = payload.get(name) else {
            bail!("{name} is not an array");
        };
        levels
            .first()
            .map(|level| Fields::required("price", Fields::of(level)?.double("price")?))
            .transpose()
    };
    let (bid, ask) = (best("bids")?, best("asks")?);
    let top = bid.zip(ask);

    // Legacy images without a slot cannot be aligned to a statistics row.
    let Some(slot) = fields.long("slot")?.filter(|s| *s > 0) else {
        return Ok(None);
    };
    Ok(Some(Image {
        slot,
        slot_index: fields.int("slotIndex")?,
        received_ns: Fields::required("receivedTimestampNs", fields.long("receivedTimestampNs")?)?,
        top,
    }))
}

fn touches(segment: &Segment, from_ns: Option<i64>, to_ns: Option<i64>) -> bool {
    from_ns.is_none_or(|from| segment.stop_ns.is_none_or(|stop| stop >= from))
        && to_ns.is_none_or(|to| segment.start_ns < to)
}

/// One market's input: its mark segments that touch the window, and its
/// events segments from [`EVENTS_LOOKBACK_NS`] before the first row in the
/// window to 1.5 s after the last.
pub fn read_market(
    archive: &Archive,
    market: &str,
    which: Segments,
    options: &Options,
    folders: (bool, bool),
) -> Result<MarketInput> {
    let mut listing = None;
    let mut check_listing = |segment: &Segment, stream| -> Result<()> {
        let id = segment.live_listing(stream, &format!("PHOENIX.{market}"))?;
        if listing.get_or_insert_with(|| id.clone()) != &id {
            bail!("cannot compare different Phoenix listings for {market}");
        }
        Ok(())
    };
    let mut mark = Vec::new();
    for segment in archive.segments(Stream::Mark, market, which)? {
        if touches(&segment, options.from_ns, options.to_ns) {
            check_listing(&segment, Stream::Mark)?;
            mark.push(SegmentRows {
                header: header(&segment)?,
                rows: segment.rows(mark_row)?,
            });
        }
    }
    let received = mark
        .iter()
        .flat_map(|segment| &segment.rows)
        .map(|row| row.received_ns)
        .filter(|&received| options.contains(received));
    let span = received.fold(None, |span: Option<(i64, i64)>, at| {
        Some(span.map_or((at, at), |(low, high)| (low.min(at), high.max(at))))
    });
    let mut events = Vec::new();
    if let Some((first, last)) = span {
        for segment in archive.segments(Stream::Events, market, which)? {
            if touches(
                &segment,
                Some(first.saturating_sub(EVENTS_LOOKBACK_NS)),
                Some(last.saturating_add(NEAR_NS + 1)),
            ) {
                check_listing(&segment, Stream::Events)?;
                let rows = segment.rows(image_row)?;
                events.push(SegmentRows {
                    header: header(&segment)?,
                    rows: rows.into_iter().flatten().collect(),
                });
            }
        }
    }
    Ok(MarketInput {
        market: market.to_owned(),
        mark_folder: folders.0,
        events_folder: folders.1,
        mark,
        events,
    })
}

/// The markets to check: `requested` (folder names), or every market
/// folder of either stream. Each is read in turn by [`read_market`] and
/// handed to `each`, so only one market's rows are held at a time.
pub fn for_each_market<T>(
    archive: &Archive,
    requested: Option<&[String]>,
    which: Segments,
    options: &Options,
    mut each: impl FnMut(MarketInput) -> T,
) -> Result<Vec<T>> {
    let mark: BTreeSet<String> = archive.markets(Stream::Mark)?.into_iter().collect();
    let events: BTreeSet<String> = archive.markets(Stream::Events)?.into_iter().collect();
    let markets: Vec<String> = match requested {
        Some(requested) => requested.to_vec(),
        None => mark.union(&events).cloned().collect(),
    };
    markets
        .iter()
        .map(|market| {
            let folders = (mark.contains(market), events.contains(market));
            Ok(each(read_market(archive, market, which, options, folders)?))
        })
        .collect()
}
