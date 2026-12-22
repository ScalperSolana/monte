//! Place each archived Phoenix trade against the book images around it.
//!
//! ```sh
//! cargo run --release -p monte-market-data --example phoenix_trade_alignment -- \
//!     /path/to/market_data [window_start_ns window_end_ns]
//! ```
//!
//! Reads every market's events rows under `<market_data_root>/phoenix/events`
//! in the order they were received (the order replay applies them) and, per
//! market, reports:
//!
//! - **Unexplained prints.** A print is explained when it is at or through
//!   the taker's touch of the image just before it in `(slot, slotIndex)`
//!   order (a buy at or above that ask, a sell at or below that bid), or
//!   between that touch and the same touch of the image just after it.
//!   Each other print is listed with its id, side, price and both images'
//!   touches. Nothing is changed: side and price are as Phoenix sent them.
//! - **Late prior images.** Trades whose image just before in slot order was
//!   received after the trade.
//! - **Trades undone by an older image.** The Engine takes a trade off the
//!   book when it arrives. When the next image received is older than the
//!   trade, that image, the venue's whole book as of its slot, puts the
//!   traded size back until an image at or past the trade's slot arrives.
//!   Reported: how many trades, how long the trade showed before the older
//!   image, how long the undo lasted, and the share of the recording's time
//!   and of one-second clock samples that fell inside an undo.
//!
//! Rows the recorder made itself (slot 0) and images without a `slotIndex`
//! have no place in slot order and are left out of both orders.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use apache_avro::Reader;
use apache_avro::types::Value;

const SECOND_NS: i64 = 1_000_000_000;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (root, window) = match args.as_slice() {
        [root] => (PathBuf::from(root), (i64::MIN, i64::MAX)),
        [root, start, end] => (PathBuf::from(root), (start.parse()?, end.parse()?)),
        _ => bail!(
            "usage: phoenix_trade_alignment <market_data_root> [window_start_ns window_end_ns]"
        ),
    };
    let events = root.join("phoenix/events");
    let mut markets: Vec<String> = std::fs::read_dir(&events)
        .with_context(|| events.display().to_string())?
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    markets.sort();
    let mut totals = Counts::default();
    for market in &markets {
        let rows = read_rows(&events.join(market), window)?;
        let counts = report(market, &rows);
        totals.add(&counts);
    }
    println!(
        "\nALL trades={} through_touch={} between={} unexplained={} late_prior_image={} undone={} clock_samples={} samples_in_undo={} ({:.3}%) time_in_undo={:.1}s of {:.1}s ({:.3}%)",
        totals.trades,
        totals.through,
        totals.between,
        totals.unexplained,
        totals.late_prior,
        totals.undone,
        totals.samples,
        totals.samples_in_undo,
        percent(totals.samples_in_undo as f64, totals.samples as f64),
        totals.undo_ns as f64 / 1e9,
        totals.span_ns as f64 / 1e9,
        percent(totals.undo_ns as f64, totals.span_ns as f64),
    );
    Ok(())
}

fn percent(part: f64, whole: f64) -> f64 {
    if whole > 0.0 {
        100.0 * part / whole
    } else {
        0.0
    }
}

#[derive(Default)]
struct Counts {
    trades: usize,
    through: usize,
    between: usize,
    unexplained: usize,
    late_prior: usize,
    undone: usize,
    samples: usize,
    samples_in_undo: usize,
    undo_ns: i64,
    span_ns: i64,
}

impl Counts {
    fn add(&mut self, other: &Self) {
        self.trades += other.trades;
        self.through += other.through;
        self.between += other.between;
        self.unexplained += other.unexplained;
        self.late_prior += other.late_prior;
        self.undone += other.undone;
        self.samples += other.samples;
        self.samples_in_undo += other.samples_in_undo;
        self.undo_ns += other.undo_ns;
        self.span_ns += other.span_ns;
    }
}

enum Event {
    /// Best bid and ask, when the image has both sides.
    Image(Option<(f64, f64)>),
    Trade {
        id: String,
        buy: bool,
        price: f64,
    },
}

struct Row {
    received_ns: i64,
    /// `(slot, slotIndex)`, `None` for rows with no place in slot order.
    key: Option<(i64, i64)>,
    event: Event,
}

fn report(market: &str, rows: &[Row]) -> Counts {
    let mut counts = Counts::default();
    let mut images: Vec<((i64, i64), i64, f64, f64)> = rows
        .iter()
        .filter_map(|row| match (&row.event, row.key) {
            (Event::Image(Some((bid, ask))), Some(key)) => Some((key, row.received_ns, *bid, *ask)),
            _ => None,
        })
        .collect();
    images.sort_by_key(|image| image.0);

    let mut unexplained = Vec::new();
    let mut undos: Vec<(i64, i64)> = Vec::new();
    let mut shown_for: Vec<i64> = Vec::new();
    for (at, row) in rows.iter().enumerate() {
        let (Event::Trade { id, buy, price }, Some(key)) = (&row.event, row.key) else {
            continue;
        };
        counts.trades += 1;
        let next = images.partition_point(|image| image.0 < key);
        if let (Some(before), Some(after)) = (
            next.checked_sub(1).map(|index| images[index]),
            images.get(next),
        ) {
            if before.1 > row.received_ns {
                counts.late_prior += 1;
            }
            let touch = |image: ((i64, i64), i64, f64, f64)| if *buy { image.3 } else { image.2 };
            let (touch_before, touch_after) = (touch(before), touch(*after));
            let through = if *buy {
                *price >= touch_before
            } else {
                *price <= touch_before
            };
            let between =
                *price >= touch_before.min(touch_after) && *price <= touch_before.max(touch_after);
            if through {
                counts.through += 1;
            } else if between {
                counts.between += 1;
            } else {
                counts.unexplained += 1;
                unexplained.push(format!(
                    "{market} unexplained {id} {} {price} at {key:?}: touch before {touch_before} at {:?}, after {touch_after} at {:?}",
                    if *buy { "Buy" } else { "Sell" },
                    before.0,
                    after.0
                ));
            }
        }
        // The next image received after the trade, in receive order.
        let mut later = rows[at + 1..]
            .iter()
            .filter_map(|row| match (&row.event, row.key) {
                (Event::Image(_), Some(image_key)) => Some((row.received_ns, image_key)),
                _ => None,
            });
        let Some((older_ns, older_key)) = later.next() else {
            continue;
        };
        if older_key >= key {
            continue;
        }
        counts.undone += 1;
        shown_for.push(older_ns - row.received_ns);
        let until = later.find(|(_, image_key)| *image_key >= key).map_or_else(
            || rows.last().unwrap().received_ns,
            |(received, _)| received,
        );
        undos.push((older_ns, until));
    }

    // Undo intervals, merged, against the recording's span and a
    // one-second clock.
    undos.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (start, end) in undos.iter().copied() {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    let lengths: Vec<i64> = undos.iter().map(|(start, end)| end - start).collect();
    if let (Some(first), Some(last)) = (rows.first(), rows.last()) {
        counts.span_ns = last.received_ns - first.received_ns;
        let mut tick = (first.received_ns / SECOND_NS + 1) * SECOND_NS;
        while tick <= last.received_ns {
            counts.samples += 1;
            if merged
                .iter()
                .any(|(start, end)| tick >= *start && tick < *end)
            {
                counts.samples_in_undo += 1;
            }
            tick += SECOND_NS;
        }
    }
    counts.undo_ns = merged.iter().map(|(start, end)| end - start).sum();
    println!(
        "{market}: trades={} through_touch={} between={} unexplained={} late_prior_image={} undone={} shown_before_undo_ms[{}] undo_ms[{}] clock_samples={} samples_in_undo={} ({:.3}%) time_in_undo={:.1}s of {:.1}s ({:.3}%)",
        counts.trades,
        counts.through,
        counts.between,
        counts.unexplained,
        counts.late_prior,
        counts.undone,
        quantiles(shown_for),
        quantiles(lengths),
        counts.samples,
        counts.samples_in_undo,
        percent(counts.samples_in_undo as f64, counts.samples as f64),
        counts.undo_ns as f64 / 1e9,
        counts.span_ns as f64 / 1e9,
        percent(counts.undo_ns as f64, counts.span_ns as f64),
    );
    for line in unexplained {
        println!("  {line}");
    }
    counts
}

fn quantiles(mut values: Vec<i64>) -> String {
    if values.is_empty() {
        return "n=0".to_owned();
    }
    values.sort_unstable();
    let at = |p: f64| {
        let rank = ((p / 100.0) * values.len() as f64).ceil() as usize;
        values[rank.clamp(1, values.len()) - 1] as f64 / 1e6
    };
    format!(
        "n={} min={:.3} p50={:.3} max={:.3}",
        values.len(),
        values[0] as f64 / 1e6,
        at(50.0),
        *values.last().unwrap() as f64 / 1e6
    )
}

/// One market's rows, segment after segment, received in the window.
fn read_rows(market_dir: &Path, (start, end): (i64, i64)) -> Result<Vec<Row>> {
    let mut files = Vec::new();
    collect_avro(market_dir, &mut files)?;
    files.sort();
    let mut rows = Vec::new();
    for file in files {
        let opened = std::fs::File::open(&file).with_context(|| file.display().to_string())?;
        for value in Reader::new(opened)? {
            let value = value?;
            let received_ns = long(field(&value, "receivedTimestampNs")?)?;
            if received_ns < start || received_ns >= end {
                continue;
            }
            let slot = long(field(&value, "slot")?)?;
            let index = match field(&value, "slotIndex")? {
                Value::Union(_, inner) if matches!(inner.as_ref(), Value::Null) => None,
                index => Some(long(index)?),
            };
            let key = index.filter(|_| slot > 0).map(|index| (slot, index));
            let Value::Union(_, payload) = field(&value, "payload")? else {
                bail!("no payload union in {}", file.display());
            };
            let payload: &Value = payload;
            let event = if let Ok(bids) = field(payload, "bids") {
                let best = |levels: &Value| -> Result<Option<f64>> {
                    let Value::Array(levels) = levels else {
                        bail!("levels are not an array");
                    };
                    levels
                        .first()
                        .map(|level| double(field(level, "price")?))
                        .transpose()
                };
                Event::Image(best(bids)?.zip(best(field(payload, "asks")?)?))
            } else {
                let side = match field(payload, "side")? {
                    Value::Enum(_, side) => side.clone(),
                    other => bail!("side {other:?}"),
                };
                let id = match field(payload, "tradeId")? {
                    Value::String(id) => id.clone(),
                    other => bail!("tradeId {other:?}"),
                };
                Event::Trade {
                    id,
                    buy: side == "Buy",
                    price: double(field(payload, "price")?)?,
                }
            };
            rows.push(Row {
                received_ns,
                key,
                event,
            });
        }
    }
    Ok(rows)
}

fn collect_avro(dir: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(dir).with_context(|| dir.display().to_string())? {
        let path = entry?.path();
        if path.is_dir() {
            collect_avro(&path, files)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "avro")
        {
            files.push(path);
        }
    }
    Ok(())
}

fn field<'a>(record: &'a Value, name: &str) -> Result<&'a Value> {
    let Value::Record(fields) = record else {
        bail!("not a record");
    };
    fields
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
        .with_context(|| format!("no field {name}"))
}

fn long(value: &Value) -> Result<i64> {
    match value {
        Value::Long(long) => Ok(*long),
        Value::Int(int) => Ok(i64::from(*int)),
        Value::Union(_, inner) => long(inner),
        other => bail!("not a long: {other:?}"),
    }
}

fn double(value: &Value) -> Result<f64> {
    match value {
        Value::Double(double) => Ok(*double),
        other => bail!("not a double: {other:?}"),
    }
}
