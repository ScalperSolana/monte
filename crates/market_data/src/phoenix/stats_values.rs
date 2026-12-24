//! A `marketStatsV2` frame as the funding and mark streams read it, and the
//! values of its entries.
//!
//! - **One entry at a time.** The frame's own fields (`slot`, `slotIndex`,
//!   `symbols`, the `stats` array) are read first; each entry is then read
//!   alone, so an entry that cannot be read costs only its own market. Its
//!   `timestamp` and `markPriceSlot` are read by hand too, so one of the
//!   wrong type does not make the entry unreadable: a bad `timestamp` fails
//!   that market's funding and mark for the frame, and a bad `markPriceSlot`
//!   its mark only.
//! - **Prices and open interest.** `markPrice`, `oraclePrice` and `midPrice`
//!   are well formed when they are a JSON number (not a string), positive,
//!   at most [`MAX_VALUE_CHARS`] characters, and read exactly as
//!   `digits[.digits][e[+-]digits]` (no sign, no float). `openInterest` may
//!   also be zero. A well-formed value is kept as the exact text sent, float
//!   noise and exponent included; anything else (a quoted number, `"NaN"`,
//!   `true`, an object or array, a negative or zero price, an oversized
//!   value) is malformed. Absent and `null` are neither: the field had no
//!   value.

use super::parse::{WireU64, excerpt, parse_decimal};
use crate::recorder_common::WsStr;
use anyhow::{Context, Result};
use monte_venues::phoenix::VENUE;
use serde::Deserialize;
use serde_json::value::RawValue;

/// The longest price or open-interest text taken: Phoenix's longest seen is
/// 18 characters (`58.105000000000004`).
pub(super) const MAX_VALUE_CHARS: usize = 40;

/// A `marketStatsV2` frame. Unknown fields, the float forecasts among them,
/// are skipped unread. `slot` and `slotIndex` may be absent or null (see
/// `funding::stats_order`); a present one must still be an unsigned
/// integer, or the whole frame is unreadable: they belong to every entry.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireStats<'a> {
    #[serde(default)]
    pub(super) slot: Option<WireU64>,
    #[serde(default)]
    pub(super) slot_index: Option<WireU64>,
    /// The markets of the subscription the frame belongs to, in Phoenix's
    /// order: each subscribe is its own stream (see `stats_coverage`).
    /// Kept raw, so that a tag of another shape never makes the frame
    /// unreadable.
    #[serde(default, borrow)]
    pub(super) symbols: Option<&'a RawValue>,
    /// The entries, each read alone by [`WireStats::entries`].
    #[serde(borrow)]
    stats: Vec<&'a RawValue>,
}

/// One market's entry in a `marketStatsV2` frame.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireMarketStats<'a> {
    #[serde(borrow)]
    pub(super) symbol: WsStr<'a>,
    /// Whole Unix seconds; read by [`WireMarketStats::venue_ns`].
    #[serde(default, borrow)]
    timestamp: Option<&'a RawValue>,
    #[serde(default, borrow)]
    pub(super) cumulative_funding_quote_lots_per_base_lot: Option<&'a RawValue>,
    #[serde(default, borrow)]
    mark_price: Option<&'a RawValue>,
    /// Read by [`WireMarketStats::mark_price_slot`].
    #[serde(default, borrow)]
    mark_price_slot: Option<&'a RawValue>,
    #[serde(default, borrow)]
    oracle_price: Option<&'a RawValue>,
    /// Read only for the mark stream (see `super::mark`).
    #[serde(default, borrow)]
    mid_price: Option<&'a RawValue>,
    /// Read only for the mark stream (see `super::mark`).
    #[serde(default, borrow)]
    open_interest: Option<&'a RawValue>,
}

/// Just an entry's market, for an entry that cannot be read whole.
#[derive(Deserialize)]
struct WireEntryHead<'a> {
    #[serde(borrow)]
    symbol: WsStr<'a>,
}

/// An entry that could not be read: its market, when even that is known.
#[derive(Debug)]
pub(super) struct UnreadableEntry {
    pub(super) symbol: Option<String>,
    pub(super) error: String,
}

/// Read a frame's own fields; its entries are read by
/// [`WireStats::entries`].
pub(super) fn parse_stats(text: &str) -> Result<WireStats<'_>> {
    serde_json::from_str(text).context("bad marketStatsV2 frame")
}

impl<'a> WireStats<'a> {
    /// Each entry, read alone, in the frame's order.
    pub(super) fn entries(
        &self,
    ) -> impl Iterator<Item = Result<WireMarketStats<'a>, UnreadableEntry>> + '_ {
        self.stats.iter().map(|raw| {
            serde_json::from_str::<WireMarketStats<'a>>(raw.get()).map_err(|err| UnreadableEntry {
                symbol: serde_json::from_str::<WireEntryHead<'_>>(raw.get())
                    .ok()
                    .map(|head| head.symbol.to_string()),
                error: format!("{err}: {}", excerpt(raw.get())),
            })
        })
    }
}

/// The four values of an entry the recorder keeps as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Field {
    MarkPrice,
    OraclePrice,
    MidPrice,
    OpenInterest,
}

impl Field {
    pub(super) const ALL: [Self; 4] = [
        Self::MarkPrice,
        Self::OraclePrice,
        Self::MidPrice,
        Self::OpenInterest,
    ];

    /// The field's name on the wire.
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::MarkPrice => "markPrice",
            Self::OraclePrice => "oraclePrice",
            Self::MidPrice => "midPrice",
            Self::OpenInterest => "openInterest",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// One value of an entry, read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Value<'a> {
    /// Absent or `null`.
    Absent,
    /// The exact JSON text sent.
    WellFormed(&'a str),
    /// Sent, but not a value the field can hold.
    Malformed { text: &'a str, reason: &'static str },
}

impl<'a> Value<'a> {
    /// The text, when the value is well formed.
    pub(super) fn well_formed(self) -> Option<&'a str> {
        match self {
            Self::WellFormed(text) => Some(text),
            Self::Absent | Self::Malformed { .. } => None,
        }
    }
}

/// Read `raw` as `field`'s value: see the module doc for the rule.
pub(super) fn read_value(raw: Option<&RawValue>, field: Field) -> Value<'_> {
    let Some(raw) = raw else {
        return Value::Absent;
    };
    let text = raw.get();
    if text == "null" {
        return Value::Absent;
    }
    let malformed = |reason| Value::Malformed { text, reason };
    if text.len() > MAX_VALUE_CHARS {
        return malformed("longer than 40 characters");
    }
    match text.as_bytes().first() {
        Some(b'-') => return malformed("signed"),
        Some(byte) if byte.is_ascii_digit() => {}
        _ => return malformed("not a JSON number"),
    }
    let Some(decimal) = parse_decimal(text) else {
        return malformed("not an exact decimal");
    };
    if decimal.is_zero() && field != Field::OpenInterest {
        return malformed("zero");
    }
    Value::WellFormed(text)
}

impl<'a> WireMarketStats<'a> {
    /// `field`'s value in this entry.
    pub(super) fn value(&self, field: Field) -> Value<'a> {
        read_value(
            match field {
                Field::MarkPrice => self.mark_price,
                Field::OraclePrice => self.oracle_price,
                Field::MidPrice => self.mid_price,
                Field::OpenInterest => self.open_interest,
            },
            field,
        )
    }

    /// The entry's `timestamp` in nanoseconds: required.
    pub(super) fn venue_ns(&self) -> Result<i64> {
        unsigned(self.timestamp, "stats timestamp")?
            .with_context(|| {
                format!(
                    "{VENUE} {} marketStatsV2 entry has no timestamp",
                    &*self.symbol
                )
            })?
            .checked_mul(1_000_000_000)
            .context("stats timestamp out of range")
    }

    /// The entry's `markPriceSlot`, `None` when absent or `null`.
    pub(super) fn mark_price_slot(&self) -> Result<Option<i64>> {
        unsigned(self.mark_price_slot, "markPriceSlot")
    }
}

impl WireMarketStats<'_> {
    /// The text of the values the mark reads (`timestamp`, `markPrice`,
    /// `markPriceSlot`), to tell a copy of an entry from a corrected one.
    pub(super) fn mark_text(&self) -> String {
        let raw = |value: Option<&RawValue>| value.map_or("", RawValue::get).to_owned();
        [self.timestamp, self.mark_price, self.mark_price_slot]
            .map(raw)
            .join("\u{0}")
    }

    /// Why the entry's `timestamp` cannot be read, `None` when it can.
    pub(super) fn timestamp_problem(&self) -> Option<&'static str> {
        match unsigned_problem(self.timestamp) {
            Some(problem) => Some(problem),
            None => match self.venue_ns() {
                Ok(_) => None,
                Err(_)
                    if unsigned(self.timestamp, "timestamp")
                        .ok()
                        .flatten()
                        .is_none() =>
                {
                    Some("absent")
                }
                Err(_) => Some("out of range"),
            },
        }
    }

    /// Why the entry's `markPriceSlot` cannot be read, `None` when it can
    /// (or it is absent).
    pub(super) fn mark_price_slot_problem(&self) -> Option<&'static str> {
        unsigned_problem(self.mark_price_slot)
    }

    /// Why the entry's funding counter cannot be read, `None` when it can.
    pub(super) fn counter_problem(&self) -> Option<&'static str> {
        let Some(raw) = self.cumulative_funding_quote_lots_per_base_lot else {
            return Some("absent");
        };
        let text = raw.get();
        if super::funding::parse_counter(text).is_ok() {
            return None;
        }
        let bare = text
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .unwrap_or(text);
        let digits = bare.strip_prefix('-').unwrap_or(bare);
        Some(
            if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) {
                "past an i64"
            } else {
                "not a decimal integer"
            },
        )
    }
}

/// Why an unsigned integer field cannot be read as an `i64`: `None` when it
/// can, or is absent or `null`.
fn unsigned_problem(raw: Option<&RawValue>) -> Option<&'static str> {
    match serde_json::from_str::<Option<WireU64>>(raw?.get()) {
        Err(_) => Some("not an unsigned integer"),
        Ok(Some(value)) if i64::try_from(value.0).is_err() => Some("out of range"),
        Ok(_) => None,
    }
}

/// An unsigned integer field, sent as a JSON number or a decimal string, as
/// an `i64`; `None` when absent or `null`.
fn unsigned(raw: Option<&RawValue>, field: &str) -> Result<Option<i64>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let value: Option<WireU64> = serde_json::from_str(raw.get()).with_context(|| {
        format!(
            "{VENUE} {field} {} is not an unsigned integer",
            excerpt(raw.get())
        )
    })?;
    value
        .map(|value| {
            i64::try_from(value.0)
                .with_context(|| format!("{VENUE} {field} {} is out of range", value.0))
        })
        .transpose()
}

/// What the exit report says about reading `marketStatsV2`.
#[derive(Debug, Default)]
pub(super) struct StatsReadCounts {
    /// Frames that could not be read: not JSON, or not a stats frame's
    /// shape.
    pub(super) unreadable_frames: u64,
    /// Entries that could not be read, and how many of them named no
    /// recorded market (or none that could be read).
    pub(super) unreadable_entries: u64,
    pub(super) unnamed_entries: u64,
    /// Malformed values, by [`Field`], of entries of recorded markets.
    malformed: [u64; 4],
}

impl StatsReadCounts {
    /// Count a malformed value of `field`; the count so far.
    pub(super) fn note_malformed(&mut self, field: Field) -> u64 {
        let count = &mut self.malformed[field.index()];
        *count += 1;
        *count
    }

    /// Count each malformed value of a recorded market's entry: each one's
    /// field, text and reason, with its field's count so far.
    pub(super) fn note_entry<'a>(
        &mut self,
        wire: &WireMarketStats<'a>,
    ) -> Vec<(Field, &'a str, &'static str, u64)> {
        Field::ALL
            .into_iter()
            .filter_map(|field| match wire.value(field) {
                Value::Malformed { text, reason } => {
                    Some((field, text, reason, self.note_malformed(field)))
                }
                Value::Absent | Value::WellFormed(_) => None,
            })
            .collect()
    }

    pub(super) fn malformed(&self, field: Field) -> u64 {
        self.malformed[field.index()]
    }

    /// The exit report's line.
    pub(super) fn report(&self) -> String {
        let values = Field::ALL
            .iter()
            .map(|field| format!("{} {}", field.name(), self.malformed(*field)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{VENUE} marketStatsV2: {} unreadable frames skipped, {} unreadable entries skipped ({} of them naming no recorded market); malformed values written as null, or for markPrice as no mark row: {values}",
            self.unreadable_frames, self.unreadable_entries, self.unnamed_entries
        )
    }
}
