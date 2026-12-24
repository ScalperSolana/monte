//! One funding row as `phoenix_funding.avsc` lays it out.

use crate::phoenix::QUOTE_LOT_DECIMALS;
use apache_avro::types::Value;

/// A funding row's `rowKind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowKind {
    SegmentSeed,
    CumulativeStep,
    IntervalAnchor,
}

impl RowKind {
    fn avro(self) -> Value {
        match self {
            Self::SegmentSeed => Value::Enum(1, "SegmentSeed".to_owned()),
            Self::CumulativeStep => Value::Enum(2, "CumulativeStep".to_owned()),
            Self::IntervalAnchor => Value::Enum(3, "IntervalAnchor".to_owned()),
        }
    }
}

/// One funding row, as the schema lays it out.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::phoenix) struct FundingRow {
    pub(in crate::phoenix) kind: RowKind,
    pub(in crate::phoenix) received_ns: i64,
    pub(in crate::phoenix) venue_ns: Option<i64>,
    /// `None` on a socket row whose frame gave no `slot`.
    pub(in crate::phoenix) slot: Option<i64>,
    /// `None` on a socket row whose frame gave no `slotIndex`.
    pub(in crate::phoenix) slot_index: Option<i32>,
    pub(in crate::phoenix) symbol: String,
    pub(in crate::phoenix) counter: i64,
    pub(in crate::phoenix) previous: Option<i64>,
    pub(in crate::phoenix) step: Option<i64>,
    pub(in crate::phoenix) funding_start_interval: Option<i64>,
    pub(in crate::phoenix) settlement_mark_price: Option<String>,
    pub(in crate::phoenix) settlement_mark_price_ticks: Option<i64>,
    pub(in crate::phoenix) settlement_mark_price_slot: Option<i64>,
    pub(in crate::phoenix) mark_price_after: Option<String>,
    pub(in crate::phoenix) oracle_price: Option<String>,
    pub(in crate::phoenix) tick_size: i64,
    pub(in crate::phoenix) base_lots_decimals: i32,
    pub(in crate::phoenix) funding_interval_seconds: Option<i32>,
    pub(in crate::phoenix) funding_period_seconds: Option<i32>,
    pub(in crate::phoenix) max_funding_rate_per_interval: Option<i64>,
    /// Socket rows only: whether the frame before this one on the same
    /// connection continues the market's chain (`None` on anchor rows and
    /// anchor-written seeds).
    pub(in crate::phoenix) chain_continues: Option<bool>,
}

fn optional<T>(value: Option<T>, wrap: impl FnOnce(T) -> Value) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(wrap(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

impl FundingRow {
    pub(in crate::phoenix) fn to_avro(&self) -> Value {
        let row = self.clone();
        Value::Record(vec![
            ("rowKind".to_owned(), row.kind.avro()),
            (
                "receivedTimestampNs".to_owned(),
                Value::Long(row.received_ns),
            ),
            (
                "venueTimestampNs".to_owned(),
                optional(row.venue_ns, Value::Long),
            ),
            ("slot".to_owned(), optional(row.slot, Value::Long)),
            ("slotIndex".to_owned(), optional(row.slot_index, Value::Int)),
            ("symbol".to_owned(), Value::String(row.symbol)),
            (
                "cumulativeFundingQuoteLotsPerBaseLot".to_owned(),
                Value::Long(row.counter),
            ),
            (
                "previousCumulative".to_owned(),
                optional(row.previous, Value::Long),
            ),
            (
                "stepQuoteLotsPerBaseLot".to_owned(),
                optional(row.step, Value::Long),
            ),
            (
                "fundingStartIntervalTimestamp".to_owned(),
                optional(row.funding_start_interval, Value::Long),
            ),
            (
                "settlementMarkPrice".to_owned(),
                optional(row.settlement_mark_price, Value::String),
            ),
            (
                "settlementMarkPriceTicks".to_owned(),
                optional(row.settlement_mark_price_ticks, Value::Long),
            ),
            (
                "settlementMarkPriceSlot".to_owned(),
                optional(row.settlement_mark_price_slot, Value::Long),
            ),
            (
                "markPriceAfter".to_owned(),
                optional(row.mark_price_after, Value::String),
            ),
            (
                "oraclePrice".to_owned(),
                optional(row.oracle_price, Value::String),
            ),
            (
                "currentFundingRate".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("tickSize".to_owned(), Value::Long(row.tick_size)),
            (
                "baseLotsDecimals".to_owned(),
                Value::Int(row.base_lots_decimals),
            ),
            (
                "quoteLotDecimals".to_owned(),
                Value::Int(i32::from(QUOTE_LOT_DECIMALS)),
            ),
            (
                "fundingIntervalSeconds".to_owned(),
                optional(row.funding_interval_seconds, Value::Int),
            ),
            (
                "fundingPeriodSeconds".to_owned(),
                optional(row.funding_period_seconds, Value::Int),
            ),
            (
                "maxFundingRatePerInterval".to_owned(),
                optional(row.max_funding_rate_per_interval, Value::Long),
            ),
            (
                "chainContinues".to_owned(),
                optional(row.chain_continues, Value::Boolean),
            ),
        ])
    }
}
