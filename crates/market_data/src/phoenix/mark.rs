//! The mark-price stream, `phoenix/mark/<SYMBOL>USDCP/`: a market's mark
//! and oracle price, with its mid price and open interest beside them, from
//! each `marketStatsV2` entry, archived only (never published on NATS).
//!
//! - A row is written when the entry's `markPrice`, `markPriceSlot` or
//!   `oraclePrice` differs from the last row the market wrote, and for the
//!   market's first entry in each segment, so every file opens with the
//!   price. `midPrice` and `openInterest` are carried on the row as they
//!   were in that entry: a change in them alone writes nothing, since the
//!   mid moves with every book image and the book stream has it.
//! - Every value is the exact JSON text Phoenix sent, never read through a
//!   float; the mark is also given in whole ticks when it is on the tick.
//! - An entry whose frame `(slot, slotIndex)` is behind the newest one the
//!   market has taken, or at it, writes nothing, by the funding stream's
//!   order rule (`stats_order`), so a lagging copy cannot write an older
//!   price after a newer one.
//! - An entry without `markPrice` writes nothing. The rule does not lean on
//!   the funding counter: an entry without one still writes its mark, and
//!   one whose funding cannot be read does too.
//! - When the market's writer is replaced after a failure, the last row is
//!   forgotten, so the next entry writes one: the rows the failed writer
//!   dropped do not hold the price back from the new one's files.

use super::funding::{Placed, StatsOrder, WireMarketStats, price_ticks};
use super::parse::{MarketUnits, WireU64};
use super::stream_writer::{Flush, StreamRow, StreamWriter};
use anyhow::{Context, Result};
use apache_avro::types::Value;
use monte_venues::phoenix::VENUE;
use serde_json::value::RawValue;
use std::time::Duration;

/// One market's mark writer, and whether it is degraded.
pub(super) type MarkWriter = StreamWriter<MarkRow>;

/// One row of `phoenix/mark`.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct MarkRow {
    pub(super) received_ns: i64,
    pub(super) venue_ns: i64,
    pub(super) slot: Option<i64>,
    pub(super) slot_index: Option<i32>,
    pub(super) symbol: String,
    pub(super) mark_price: String,
    pub(super) mark_price_ticks: Option<i64>,
    pub(super) mark_price_slot: Option<i64>,
    pub(super) oracle_price: Option<String>,
    pub(super) mid_price: Option<String>,
    pub(super) open_interest: Option<String>,
}

/// How often mark rows are written through while the timed flush is off.
/// The write-through still has to come: it is what shows a reopened writer
/// works.
pub(super) const UNTIMED_FLUSH: Duration = Duration::from_secs(60);

impl StreamRow for MarkRow {
    const STREAM: &'static str = "mark";
    const LABEL: &'static str = "PHOENIX mark";

    /// The stream gets about a row a second per market (`markPriceSlot`
    /// moves in most frames), so the writer thread writes rows through on
    /// the book's timed flush interval, in one Avro block each, not row by
    /// row: a row per block would make the stream several times larger
    /// (estimated: about 110 bytes a row, against the 24 to 29 measured
    /// under zstandard with a block a minute). A killed process loses about
    /// that interval of marks; with the timed flush off, about the last
    /// minute ([`UNTIMED_FLUSH`]).
    fn flush(timed: Option<Duration>) -> Flush {
        Flush::After(timed.unwrap_or(UNTIMED_FLUSH))
    }

    fn received_ns(&self) -> i64 {
        self.received_ns
    }

    /// The row as an Avro record of `phoenix_mark.avsc`.
    fn to_avro(&self) -> Value {
        let opt_long = |v: Option<i64>| match v {
            Some(v) => Value::Union(1, Box::new(Value::Long(v))),
            None => Value::Union(0, Box::new(Value::Null)),
        };
        let opt_string = |v: &Option<String>| match v {
            Some(v) => Value::Union(1, Box::new(Value::String(v.clone()))),
            None => Value::Union(0, Box::new(Value::Null)),
        };
        Value::Record(vec![
            ("receivedTimestampNs".into(), Value::Long(self.received_ns)),
            ("venueTimestampNs".into(), Value::Long(self.venue_ns)),
            ("slot".into(), opt_long(self.slot)),
            (
                "slotIndex".into(),
                match self.slot_index {
                    Some(v) => Value::Union(1, Box::new(Value::Int(v))),
                    None => Value::Union(0, Box::new(Value::Null)),
                },
            ),
            ("symbol".into(), Value::String(self.symbol.clone())),
            ("markPrice".into(), Value::String(self.mark_price.clone())),
            ("markPriceTicks".into(), opt_long(self.mark_price_ticks)),
            ("markPriceSlot".into(), opt_long(self.mark_price_slot)),
            ("oraclePrice".into(), opt_string(&self.oracle_price)),
            ("midPrice".into(), opt_string(&self.mid_price)),
            ("openInterest".into(), opt_string(&self.open_interest)),
        ])
    }
}

/// What decides whether an entry writes a row: its mark, mark slot and
/// oracle price.
type MarkKey = (String, Option<i64>, Option<String>);

/// One market's on-change rule: the last row's key and the segment it fell
/// in, and the order of the market's entries.
#[derive(Default)]
pub(super) struct MarkTracker {
    last: Option<(MarkKey, i64)>,
    order: StatsOrder,
    /// Entries at or behind the newest `(slot, slotIndex)` the market has
    /// taken.
    pub(super) out_of_order: u64,
    /// Entries that came without a `markPrice`.
    pub(super) unmarked: u64,
}

impl MarkTracker {
    /// The row for this entry, or `None` when it carries no mark, is out of
    /// order, or changes nothing in the segment of `segment_start`.
    pub(super) fn observe(
        &mut self,
        entry: &WireMarketStats<'_>,
        slot: Option<WireU64>,
        slot_index: Option<WireU64>,
        received_ns: i64,
        segment_start: i64,
        units: MarketUnits,
    ) -> Result<Option<MarkRow>> {
        let slot = slot.map(|s| long(s.0, "stats slot")).transpose()?;
        let slot_index = slot_index
            .map(|i| i32::try_from(i.0).context("stats slotIndex out of range"))
            .transpose()?;
        let mark_slot = entry
            .mark_price_slot
            .map(|s| long(s.0, "markPriceSlot"))
            .transpose()?;
        let venue_ns = long(entry.timestamp.0, "stats timestamp")?
            .checked_mul(1_000_000_000)
            .context("stats timestamp out of range")?;
        if matches!(
            self.order.place((slot, slot_index)),
            Placed::Behind | Placed::Same
        ) {
            self.out_of_order += 1;
            return Ok(None);
        }
        let Some(mark) = entry.mark_price.map(text) else {
            self.unmarked += 1;
            return Ok(None);
        };
        let key = (mark, mark_slot, entry.oracle_price.map(text));
        if self
            .last
            .as_ref()
            .is_some_and(|(last, segment)| *last == key && *segment == segment_start)
        {
            return Ok(None);
        }
        let row = MarkRow {
            received_ns,
            venue_ns,
            slot,
            slot_index,
            symbol: entry.symbol.to_string(),
            mark_price_ticks: price_ticks(&key.0, units),
            mark_price: key.0.clone(),
            mark_price_slot: key.1,
            oracle_price: key.2.clone(),
            mid_price: entry.mid_price.map(text),
            open_interest: entry.open_interest.map(text),
        };
        self.last = Some((key, segment_start));
        Ok(Some(row))
    }

    /// Forget the last row, so the next entry writes one: the market's
    /// writer was replaced.
    pub(super) fn forget(&mut self) {
        self.last = None;
    }
}

/// A value's JSON text, exactly as sent.
fn text(raw: &RawValue) -> String {
    raw.get().to_owned()
}

fn long(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("{VENUE} {field} {value} is out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::phoenix::funding::parse_stats;

    const UNITS: MarketUnits = MarketUnits {
        tick_size_quote_lots: 1,
        base_lots_decimals: 2,
    };

    fn frame(mark: &str, mark_slot: u64, oracle: Option<&str>) -> String {
        frame_at(10, mark, mark_slot, oracle)
    }

    /// A SOL entry in a frame at `slot`: each frame of a test is at a new
    /// slot, so the order rule takes it.
    fn frame_at(slot: u64, mark: &str, mark_slot: u64, oracle: Option<&str>) -> String {
        let oracle = oracle.map_or(String::new(), |o| format!(r#","oraclePrice":{o}"#));
        format!(
            r#"{{"channel":"marketStatsV2","symbols":["SOL"],"slot":{slot},"slotIndex":3,"stats":[{{"symbol":"SOL","timestamp":1797847017,"cumulativeFundingQuoteLotsPerBaseLot":"5","markPrice":{mark},"markPriceSlot":{mark_slot}{oracle}}}]}}"#
        )
    }

    fn observe(tracker: &mut MarkTracker, text: &str, at: i64) -> Option<MarkRow> {
        observe_in(tracker, text, at, 0)
    }

    fn observe_in(tracker: &mut MarkTracker, text: &str, at: i64, segment: i64) -> Option<MarkRow> {
        let stats = parse_stats(text).unwrap();
        tracker
            .observe(
                &stats.stats[0],
                stats.slot,
                stats.slot_index,
                at,
                segment,
                UNITS,
            )
            .unwrap()
    }

    fn schema() -> apache_avro::Schema {
        apache_avro::Schema::parse_str(include_str!("../../schemas/phoenix_mark.avsc")).unwrap()
    }

    #[test]
    fn first_frame_writes_a_row_with_the_exact_text() {
        let mut t = MarkTracker::default();
        let row = observe(&mut t, &frame("58.12", 9, Some("58.1")), 1).unwrap();
        assert_eq!(row.mark_price, "58.12");
        assert_eq!(row.oracle_price.as_deref(), Some("58.1"));
        assert_eq!(row.mark_price_slot, Some(9));
        assert_eq!((row.slot, row.slot_index), (Some(10), Some(3)));
        assert_eq!(row.venue_ns, 1_797_847_017_000_000_000);
        assert_eq!(row.mark_price_ticks, price_ticks("58.12", UNITS));
        assert!(row.to_avro().validate(&schema()));
    }

    #[test]
    fn an_unchanged_frame_writes_nothing() {
        let mut t = MarkTracker::default();
        assert!(observe(&mut t, &frame_at(10, "58.12", 9, Some("58.1")), 1).is_some());
        assert!(observe(&mut t, &frame_at(11, "58.12", 9, Some("58.1")), 2).is_none());
    }

    #[test]
    fn a_change_in_mark_slot_or_oracle_writes_a_row() {
        let mut t = MarkTracker::default();
        observe(&mut t, &frame_at(10, "58.12", 9, Some("58.1")), 1).unwrap();
        assert!(observe(&mut t, &frame_at(11, "58.13", 9, Some("58.1")), 2).is_some());
        assert!(observe(&mut t, &frame_at(12, "58.13", 11, Some("58.1")), 3).is_some());
        assert!(observe(&mut t, &frame_at(13, "58.13", 11, Some("58.2")), 4).is_some());
    }

    #[test]
    fn missing_oracle_is_null_and_missing_mark_is_skipped() {
        let mut t = MarkTracker::default();
        let row = observe(&mut t, &frame("58.12", 9, None), 1).unwrap();
        assert!(row.oracle_price.is_none());
        assert!(row.to_avro().validate(&schema()));
        let no_mark = r#"{"channel":"marketStatsV2","symbols":["SOL"],"slot":10,"slotIndex":3,"stats":[{"symbol":"SOL","timestamp":1797847017}]}"#;
        let mut t = MarkTracker::default();
        assert!(observe(&mut t, no_mark, 1).is_none());
        assert_eq!(t.unmarked, 1);
    }

    /// The mid and the open interest ride on the row as sent, null when
    /// absent, and a change in them alone writes nothing.
    #[test]
    fn mid_and_open_interest_are_carried_and_write_no_row_alone() {
        let with = |slot: u64, mid: &str, oi: &str| {
            format!(
                r#"{{"channel":"marketStatsV2","slot":{slot},"slotIndex":0,"stats":[{{"symbol":"SOL","timestamp":1797847017,"markPrice":58.09,"markPriceSlot":9,"oraclePrice":58.09,"midPrice":{mid},"openInterest":{oi}}}]}}"#
            )
        };
        let mut t = MarkTracker::default();
        let row = observe(&mut t, &with(10, "58.105000000000004", "185079.41"), 1).unwrap();
        assert_eq!(row.mid_price.as_deref(), Some("58.105000000000004"));
        assert_eq!(row.open_interest.as_deref(), Some("185079.41"));
        assert!(row.to_avro().validate(&schema()));
        assert!(
            observe(&mut t, &with(11, "58.2", "185080"), 2).is_none(),
            "mid and open interest alone write nothing"
        );
        let row = observe(&mut t, &frame_at(12, "58.1", 9, Some("58.09")), 3).unwrap();
        assert_eq!((row.mid_price, row.open_interest), (None, None));
    }

    /// A frame behind the newest one taken, or a copy of its key, writes
    /// nothing, even with a different price; a later one is compared with
    /// the last row.
    #[test]
    fn a_frame_out_of_order_writes_nothing() {
        let mut t = MarkTracker::default();
        observe(&mut t, &frame_at(20, "58.12", 19, Some("58.1")), 1).unwrap();
        assert!(observe(&mut t, &frame_at(19, "58.00", 18, Some("58.0")), 2).is_none());
        assert!(observe(&mut t, &frame_at(20, "58.13", 19, Some("58.1")), 3).is_none());
        assert_eq!(t.out_of_order, 2);
        assert!(observe(&mut t, &frame_at(21, "58.12", 19, Some("58.1")), 4).is_none());
        let row = observe(&mut t, &frame_at(22, "58.14", 21, Some("58.1")), 5).unwrap();
        assert_eq!(row.mark_price, "58.14");
    }

    /// A market's first entry in a segment writes a row even when nothing
    /// changed, so every file opens with the price; forgetting the last row
    /// does the same.
    #[test]
    fn each_segment_and_a_forget_start_with_a_row() {
        let mut t = MarkTracker::default();
        let unchanged = |slot| frame_at(slot, "58.12", 9, Some("58.1"));
        assert!(observe_in(&mut t, &unchanged(10), 1, 0).is_some());
        assert!(observe_in(&mut t, &unchanged(11), 2, 0).is_none());
        let row = observe_in(&mut t, &unchanged(12), 3, 900).unwrap();
        assert_eq!(row.received_ns, 3);
        assert!(observe_in(&mut t, &unchanged(13), 4, 900).is_none());
        t.forget();
        assert!(observe_in(&mut t, &unchanged(14), 5, 900).is_some());
    }

    /// A frame without a `slot` or `slotIndex`, and an entry without a
    /// `markPriceSlot`, write a row with those fields null: the frame is
    /// taken in the order it came.
    #[test]
    fn missing_slots_are_null() {
        let text = r#"{"channel":"marketStatsV2","stats":[{"symbol":"SOL","timestamp":1797847017,"markPrice":58.12,"oraclePrice":58.1}]}"#;
        let mut t = MarkTracker::default();
        let row = observe(&mut t, text, 1).unwrap();
        assert_eq!(
            (row.slot, row.slot_index, row.mark_price_slot),
            (None, None, None)
        );
        assert!(row.to_avro().validate(&schema()));
        let later = text.replace("58.12", "58.13");
        assert!(observe(&mut t, &later, 2).is_some(), "taken, not skipped");
        assert_eq!(t.out_of_order, 0);
    }

    /// An entry without the funding counter still writes its mark.
    #[test]
    fn an_entry_without_a_funding_counter_writes_its_mark() {
        let text = r#"{"channel":"marketStatsV2","slot":10,"slotIndex":3,"stats":[{"symbol":"SOL","timestamp":1797847017,"markPrice":58.12,"markPriceSlot":9}]}"#;
        let row = observe(&mut MarkTracker::default(), text, 1).unwrap();
        assert_eq!(row.mark_price, "58.12");
    }
}
