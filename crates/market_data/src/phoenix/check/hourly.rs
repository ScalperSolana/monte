//! Compare one complete UTC hour of the live archive with a saved Phoenix
//! candle. Live trade rows represent taker orders. Only a lower bound on
//! fill count and floating-point totals can be checked with this schema.

use super::archive::{Archive, Fields, Segments, Stream};
use anyhow::{Context, Result, ensure};
use apache_avro::types::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

const HOUR_MS: i64 = 3_600_000;
const RECEIVE_LAG_NS: i64 = 10_000_000_000;

/// The relative float noise allowed on a candle's prices.
const PRICE_NOISE: f64 = 1e-9;

/// One hourly candle, the fields compared.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Candle {
    /// The hour's start, Unix ms.
    pub time: i64,
    pub low: f64,
    pub high: f64,
    pub volume: f64,
    pub volume_quote: f64,
    pub trade_count: i64,
}

/// The candles in Phoenix's answer, an array of objects.
pub fn parse_candles(text: &str) -> Result<Vec<Candle>> {
    serde_json::from_str(text).context("the candles answer is not an array of candles")
}

#[derive(Default)]
struct Trades {
    ids: BTreeSet<i64>,
    volume: f64,
    quote: f64,
}

fn close(a: f64, b: f64) -> bool {
    a.is_finite() && b.is_finite() && (a - b).abs() <= PRICE_NOISE * a.abs().max(b.abs())
}

impl Trades {
    fn add(&mut self, candle: &Candle, id: i64, price: f64, size: f64) -> Result<()> {
        ensure!(
            id >= 0 && self.ids.insert(id),
            "invalid or duplicate trade {id}"
        );
        ensure!(
            price.is_finite() && size.is_finite() && price > 0.0 && size > 0.0,
            "invalid values on trade {id}"
        );
        ensure!(
            price >= candle.low * (1.0 - PRICE_NOISE) && price <= candle.high * (1.0 + PRICE_NOISE),
            "trade {id} outside candle range"
        );
        self.volume += size;
        self.quote += price * size;
        Ok(())
    }

    fn compare(&self, candle: &Candle) -> Result<usize> {
        for (a, b) in self.ids.iter().zip(self.ids.iter().skip(1)) {
            ensure!(b - a == 1, "trade sequence gap between {a} and {b}");
        }
        let count = self.ids.len();
        ensure!(
            candle.trade_count >= count as i64 && (count == 0) == (candle.trade_count == 0),
            "{count} taker orders inconsistent with {} fills",
            candle.trade_count
        );
        ensure!(
            close(self.volume, candle.volume) && close(self.quote, candle.volume_quote),
            "recorded volume {} and notional {} differ from candle {} and {}",
            self.volume,
            self.quote,
            candle.volume,
            candle.volume_quote
        );
        Ok(count)
    }
}

/// Require continuous finalized segments through ten seconds after the
/// hour, and the same live listing throughout. Bucket by venue time even
/// when a fill arrives in the next segment. Return the taker order count.
pub fn reconcile(archive: &Archive, symbol: &str, candle: &Candle) -> Result<usize> {
    ensure!(
        candle.time >= 0 && candle.time % HOUR_MS == 0,
        "expected a UTC hour in ms"
    );
    let start = candle
        .time
        .checked_mul(1_000_000)
        .context("invalid candle time")?;
    let end = start
        .checked_add(HOUR_MS * 1_000_000)
        .context("hour overflow")?;
    let until = end.checked_add(RECEIVE_LAG_NS).context("window overflow")?;
    let market = super::funding::market_dir_of(symbol);
    let mut trades = Trades::default();
    let mut reached = start;
    let mut asset = None;
    for segment in archive.segments(Stream::Events, &market, Segments::Finalized)? {
        let stop = segment.stop_ns.context("unfinalized events")?;
        if stop <= start || segment.start_ns >= until {
            continue;
        }
        ensure!(
            segment.start_ns <= reached,
            "incomplete events coverage at {reached}"
        );
        reached = reached.max(stop);
        let (native, id) = segment.live_listing(Stream::Events, &format!("PHOENIX.{market}"))?;
        ensure!(
            native == symbol && *asset.get_or_insert(id) == id,
            "different Phoenix listing"
        );
        let read = |value: &Value| -> Result<()> {
            let fields = Fields::of(value)?;
            let kind = Fields::required("eventType", fields.symbol("eventType")?)?;
            if kind == "Snapshot" {
                return Ok(());
            }
            ensure!(kind == "Trade", "unexpected live event type {kind}");
            let venue = Fields::required("timestampNs", fields.long("timestampNs")?)?;
            if !(start..end).contains(&venue) {
                return Ok(());
            }
            let payload = Fields::of(Fields::required("payload", fields.get("payload"))?)?;
            trades.add(
                candle,
                Fields::required("sourceSequence", fields.long("sourceSequence")?)?,
                Fields::required("price", payload.double("price")?)?,
                Fields::required("size", payload.double("size")?)?,
            )
        };
        segment.each_row(read, |_| {})?;
    }
    ensure!(
        reached >= until,
        "incomplete events coverage through {until}"
    );
    trades.compare(candle)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candle() -> Candle {
        parse_candles(r#"[{"time":0,"low":1,"high":3,"volume":4,"volumeQuote":6,"tradeCount":5}]"#)
            .unwrap()[0]
    }

    #[test]
    fn multi_fill_orders_can_arrive_out_of_sequence() {
        let c = candle();
        let mut trades = Trades::default();
        trades.add(&c, 9, 3.0, 1.0).unwrap();
        trades.add(&c, 8, 1.0, 3.0).unwrap();
        assert_eq!(trades.compare(&c).unwrap(), 2);
        assert!(
            trades
                .compare(&Candle {
                    volume_quote: 7.0,
                    ..c
                })
                .is_err()
        );
        assert!(
            trades
                .compare(&Candle {
                    trade_count: 1,
                    ..c
                })
                .is_err()
        );
    }

    #[test]
    fn reject_gaps_duplicates_and_invalid_prints() {
        let c = candle();
        let mut trades = Trades::default();
        trades.add(&c, 7, 1.0, 3.0).unwrap();
        trades.add(&c, 9, 3.0, 1.0).unwrap();
        assert!(trades.compare(&c).unwrap_err().to_string().contains("gap"));
        assert!(trades.add(&c, 9, 3.0, 1.0).is_err());
        assert!(trades.add(&c, 8, 4.0, 1.0).is_err());
    }
}
