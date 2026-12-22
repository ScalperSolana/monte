//! Allocation-lean parsing of Phoenix's public websocket frames.
//!
//! Every frame is a JSON object routed on its `channel`:
//!
//! - `l2Book`: a whole book image,
//!   `{"channel":"l2Book","coin":"SOL","timestamp":1797567964,"slot":482871074,"slotIndex":280,"bids":[[55.71,19.0],...],"asks":[...]}`.
//!   Prices (USDC per base unit) and sizes (base units) are JSON numbers
//!   printed with at most the market's decimals, so they are read as their
//!   number text and checked against the market's tick and lot in integers.
//! - `trades`: one taker order each, with exact lots and a per-market
//!   `tradeSequenceNumber`. Its integers are JSON strings (`"482872784"`).
//! - `marketStatsV2`: every recorded market's stats about once a second,
//!   read for its funding counter only (`super::funding`).
//! - `subscriptionStatus`: the ack of a subscribe.
//! - `error`: a rejected request.
//!
//! The wire shapes follow the Rise SDK 0.21.2 (`rust/types/src/ws.rs`
//! `L2BookMessage`, `ErrorMessage`, `SubscriptionStatusMessage`;
//! `rust/types/src/trades.rs` `TradeEvent`) and the captured frames in
//! `tests/fixtures/phoenix/messages.jsonl`. Like the SDK's `JsSafeU64`, an
//! integer field may be a JSON number or a string.

use super::book_order::BookKey;
use crate::level_events::{Level, TradeExtra};
use crate::recorder_common::{WsStr, raw_field, raw_str};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value;
use monte_core::Side;
use monte_venues::phoenix::{MarketDefinition, QUOTE_LOT_DECIMALS, VENUE};
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use serde_json::value::RawValue;
use std::fmt;

/// One parsed websocket frame.
pub(super) enum WireFrame<'a> {
    Book(WireBook<'a>),
    /// An `l2Book` image whose levels cannot be read, with what places it:
    /// recorded as an empty book for its market alone.
    BadBook(BadBook<'a>),
    Trades(WireTrades<'a>),
    /// A `marketStatsV2` frame's text, parsed by `super::funding`, where a
    /// bad one is counted and skipped rather than stopping the book stream.
    Stats(&'a str),
    /// An `error` frame about the `marketStatsV2` subscription, which leaves
    /// the markets it names uncovered rather than stopping the recorder.
    StatsError(&'a str),
    Ack(WireAck<'a>),
}

/// An `l2Book` image.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireBook<'a> {
    #[serde(borrow)]
    pub(super) coin: WsStr<'a>,
    /// Whole Unix seconds.
    pub(super) timestamp: WireU64,
    pub(super) slot: WireU64,
    /// Optional in the SDK (`L2BookMessage.slot_index: Option<u32>`):
    /// absent or `null` is `None` (see `super::book_order`).
    #[serde(default)]
    pub(super) slot_index: Option<WireU64>,
    #[serde(borrow)]
    pub(super) bids: Vec<WireLevel<'a>>,
    #[serde(borrow)]
    pub(super) asks: Vec<WireLevel<'a>>,
    /// Set only on a subscription that asked to bypass the commodities
    /// after-hours execution band, which this recorder never does. Kept as
    /// its JSON text, so that a malformed flag is judged by
    /// [`check_execution_band`] rather than failing the levels' parse.
    #[serde(default, borrow)]
    bypass_execution_band: Option<&'a RawValue>,
}

/// The parts of an `l2Book` image that place it, and its band flag, read
/// when its levels cannot be.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBookHead<'a> {
    #[serde(borrow)]
    coin: WsStr<'a>,
    timestamp: WireU64,
    slot: WireU64,
    #[serde(default)]
    slot_index: Option<WireU64>,
    #[serde(default, borrow)]
    bypass_execution_band: Option<&'a RawValue>,
}

/// An `l2Book` image whose levels could not be read.
pub(super) struct BadBook<'a> {
    pub(super) coin: WsStr<'a>,
    pub(super) timestamp: WireU64,
    pub(super) slot: WireU64,
    pub(super) slot_index: Option<WireU64>,
    /// Why its levels could not be read.
    pub(super) error: String,
}

/// `[price, size]`, both kept as their JSON number text.
#[derive(Deserialize)]
pub(super) struct WireLevel<'a>(
    #[serde(borrow)] pub(super) &'a RawValue,
    #[serde(borrow)] pub(super) &'a RawValue,
);

/// A `trades` message: one market's trades.
#[derive(Deserialize)]
pub(super) struct WireTrades<'a> {
    #[serde(borrow)]
    pub(super) symbol: WsStr<'a>,
    #[serde(borrow)]
    pub(super) trades: Vec<WireTrade<'a>>,
}

/// One taker order's trade.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireTrade<'a> {
    pub(super) slot: WireU64,
    pub(super) slot_index: WireU64,
    /// Whole Unix seconds.
    pub(super) timestamp: WireU64,
    #[serde(borrow)]
    pub(super) symbol: WsStr<'a>,
    #[serde(borrow)]
    pub(super) taker: WsStr<'a>,
    pub(super) trade_sequence_number: WireU64,
    #[serde(borrow)]
    pub(super) side: WsStr<'a>,
    pub(super) base_lots_filled: WireU64,
    pub(super) quote_lots_filled: WireU64,
    pub(super) fee_in_quote_lots: WireU64,
    pub(super) num_fills: WireU64,
    #[serde(default, borrow)]
    pub(super) flight_market_fee: Option<WireBuilderFee<'a>>,
}

/// `flightMarketFee`: a builder fee the trade paid.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireBuilderFee<'a> {
    #[serde(borrow)]
    pub(super) builder_authority: WsStr<'a>,
    pub(super) fee_in_quote_lots: WireU64,
    #[serde(default)]
    pub(super) trade_event_index: Option<WireU64>,
}

/// A `subscriptionStatus` ack.
#[derive(Deserialize)]
pub(super) struct WireAck<'a> {
    #[serde(borrow)]
    pub(super) status: WsStr<'a>,
    #[serde(borrow)]
    pub(super) subscription: WireAckSubscription<'a>,
}

/// The subscription an ack echoes. The book ack names its market `coin`, the
/// trades ack `marketSymbol` (sent as `symbol`; the server takes both), the
/// `marketStatsV2` ack every market of its one subscribe as `symbols`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireAckSubscription<'a> {
    #[serde(borrow)]
    pub(super) channel: WsStr<'a>,
    #[serde(default, borrow)]
    coin: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    symbol: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    market_symbol: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    symbols: Option<Vec<WsStr<'a>>>,
}

impl WireAckSubscription<'_> {
    pub(super) fn market(&self) -> Option<&str> {
        self.coin
            .as_deref()
            .or(self.symbol.as_deref())
            .or(self.market_symbol.as_deref())
    }

    /// The markets of a `symbols` ack, sorted and joined with `,`, so an
    /// ack matches its subscribe whatever order it lists them in.
    pub(super) fn symbol_set(&self) -> Option<String> {
        self.symbols.as_ref().map(|symbols| {
            let mut names: Vec<&str> = symbols.iter().map(|symbol| &**symbol).collect();
            names.sort_unstable();
            names.join(",")
        })
    }
}

/// The fields a frame is routed on.
#[derive(Deserialize)]
struct WireRoute<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
    /// On an `error` frame, the subscribe it refuses, echoed:
    /// `{"channel":"error","error":"...","code":400,"subscription":{"channel":"marketStatsV2","symbols":[...]}}`.
    #[serde(default, borrow)]
    subscription: Option<WireRouteSubscription<'a>>,
}

#[derive(Deserialize)]
struct WireRouteSubscription<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
}

/// An unsigned integer sent as a JSON number or a decimal string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WireU64(pub(super) u64);

impl<'de> Deserialize<'de> for WireU64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireU64Visitor;

        impl Visitor<'_> for WireU64Visitor {
            type Value = WireU64;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("an unsigned integer or its decimal string")
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<WireU64, E> {
                Ok(WireU64(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<WireU64, E> {
                u64::try_from(value)
                    .map(WireU64)
                    .map_err(|_| E::custom(format!("negative integer {value}")))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<WireU64, E> {
                // `u64::from_str` takes a leading `+`; the wire never sends one.
                if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(E::custom(format!("not an unsigned integer: {value:?}")));
                }
                value
                    .parse()
                    .map(WireU64)
                    .map_err(|_| E::custom(format!("not an unsigned integer: {value:?}")))
            }
        }

        deserializer.deserialize_any(WireU64Visitor)
    }
}

/// How much of an unexpected frame an error repeats.
const ERROR_TEXT_CHARS: usize = 512;

pub(super) fn excerpt(text: &str) -> &str {
    match text.char_indices().nth(ERROR_TEXT_CHARS) {
        Some((end, _)) => &text[..end],
        None => text,
    }
}

/// The one policy for an image's `bypassExecutionBand`, whichever way its
/// levels read: absent, `null` or `false` is the band this recorder
/// subscribes ([`super::ws::EXECUTION_BAND`]); `true`, which it never asks
/// for, and anything that is not a boolean or `null` are errors, which stop
/// the recorder.
fn check_execution_band(coin: &str, flag: Option<&RawValue>) -> Result<()> {
    let Some(flag) = flag else {
        return Ok(());
    };
    match serde_json::from_str::<Option<bool>>(flag.get()) {
        Ok(None | Some(false)) => Ok(()),
        Ok(Some(true)) => bail!(
            "{VENUE} {coin} sent an l2Book image that bypasses the execution band, which was not asked for"
        ),
        Err(_) => bail!(
            "{VENUE} {coin} sent an l2Book image whose bypassExecutionBand is neither a boolean nor null: {}",
            excerpt(flag.get())
        ),
    }
}

fn checked_book(book: WireBook<'_>) -> Result<WireFrame<'_>> {
    check_execution_band(&book.coin, book.bypass_execution_band)?;
    Ok(WireFrame::Book(book))
}

/// Parse one text frame. Book and trade frames take a prefix fast path that
/// reads the frame once; anything else is routed on `channel`, and a frame
/// that is not a book, trades, stats or an ack is an error: an `error`
/// frame, an unknown channel or a frame without one all stop the recorder.
/// A book image whose levels are not `[price, size]` pairs, but whose
/// market, time and slot can be read, is returned as [`WireFrame::BadBook`].
/// Either way its `bypassExecutionBand` is checked first. The exception is
/// an `error` frame whose echoed subscription is `marketStatsV2`, returned
/// as [`WireFrame::StatsError`].
pub(super) fn parse_frame(text: &str) -> Result<WireFrame<'_>> {
    if text.starts_with(r#"{"channel":"l2Book","#) {
        if let Ok(book) = serde_json::from_str(text) {
            return checked_book(book);
        }
    } else if text.starts_with(r#"{"channel":"trades","#)
        && let Ok(trades) = serde_json::from_str(text)
    {
        return Ok(WireFrame::Trades(trades));
    }
    let route: WireRoute<'_> = serde_json::from_str(text)
        .with_context(|| format!("bad {VENUE} websocket frame: {}", excerpt(text)))?;
    let channel = route.channel.and_then(raw_str);
    match channel.as_deref() {
        Some("l2Book") => match serde_json::from_str(text) {
            Ok(book) => checked_book(book),
            Err(err) => match serde_json::from_str::<WireBookHead<'_>>(text) {
                Ok(head) => {
                    check_execution_band(&head.coin, head.bypass_execution_band)?;
                    Ok(WireFrame::BadBook(BadBook {
                        coin: head.coin,
                        timestamp: head.timestamp,
                        slot: head.slot,
                        slot_index: head.slot_index,
                        error: format!("unreadable levels: {err}"),
                    }))
                }
                Err(_) => {
                    Err(err).with_context(|| format!("bad {VENUE} l2Book frame: {}", excerpt(text)))
                }
            },
        },
        Some("trades") => serde_json::from_str(text)
            .map(WireFrame::Trades)
            .with_context(|| format!("bad {VENUE} trades frame: {}", excerpt(text))),
        Some("marketStatsV2") => Ok(WireFrame::Stats(text)),
        Some("subscriptionStatus") => serde_json::from_str(text)
            .map(WireFrame::Ack)
            .with_context(|| format!("bad {VENUE} subscriptionStatus frame: {}", excerpt(text))),
        Some("error")
            if route
                .subscription
                .as_ref()
                .and_then(|subscription| subscription.channel)
                .and_then(raw_str)
                .as_deref()
                == Some("marketStatsV2") =>
        {
            Ok(WireFrame::StatsError(text))
        }
        Some("error") => bail!("{VENUE} websocket error: {}", excerpt(text)),
        Some(other) => bail!(
            "{VENUE} websocket sent channel {other:?}, which nothing subscribed to: {}",
            excerpt(text)
        ),
        None => bail!("{VENUE} websocket frame has no channel: {}", excerpt(text)),
    }
}

/// A JSON number's text read exactly: `digits * 10^exponent`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Decimal {
    digits: u128,
    exponent: i32,
}

/// Parse a non-negative JSON number (`55.71`, `19.0`, `1.2e-5`) without
/// floats. A sign, an empty part, or more digits than a `u128` holds is
/// refused.
pub(super) fn parse_decimal(text: &str) -> Option<Decimal> {
    let bytes = text.as_bytes();
    let mut at = 0;
    let mut digits: u128 = 0;
    let mut exponent: i32 = 0;
    let mut seen_digit = false;
    while at < bytes.len() && bytes[at].is_ascii_digit() {
        digits = digits
            .checked_mul(10)?
            .checked_add(u128::from(bytes[at] - b'0'))?;
        seen_digit = true;
        at += 1;
    }
    if !seen_digit {
        return None;
    }
    if at < bytes.len() && bytes[at] == b'.' {
        at += 1;
        let start = at;
        while at < bytes.len() && bytes[at].is_ascii_digit() {
            digits = digits
                .checked_mul(10)?
                .checked_add(u128::from(bytes[at] - b'0'))?;
            exponent -= 1;
            at += 1;
        }
        if at == start {
            return None;
        }
    }
    if at < bytes.len() && matches!(bytes[at], b'e' | b'E') {
        at += 1;
        let negative = match bytes.get(at) {
            Some(b'-') => {
                at += 1;
                true
            }
            Some(b'+') => {
                at += 1;
                false
            }
            _ => false,
        };
        let start = at;
        let mut power: i32 = 0;
        while at < bytes.len() && bytes[at].is_ascii_digit() {
            power = power
                .checked_mul(10)?
                .checked_add(i32::from(bytes[at] - b'0'))?;
            at += 1;
        }
        if at == start {
            return None;
        }
        exponent = if negative {
            exponent.checked_sub(power)?
        } else {
            exponent.checked_add(power)?
        };
    }
    (at == bytes.len()).then_some(Decimal { digits, exponent })
}

/// `value * 10^shift` as a whole number: `None` if it has a fraction left or
/// does not fit.
pub(super) fn scaled_units(value: Decimal, shift: i32) -> Option<u128> {
    let exponent = value.exponent.checked_add(shift)?;
    if value.digits == 0 {
        return Some(0);
    }
    if exponent >= 0 {
        value
            .digits
            .checked_mul(10u128.checked_pow(u32::try_from(exponent).ok()?)?)
    } else {
        let divisor = 10u128.checked_pow(exponent.unsigned_abs())?;
        value
            .digits
            .is_multiple_of(divisor)
            .then(|| value.digits / divisor)
    }
}

/// `numerator / denominator` rounded to the nearest `f64`, ties to even, as
/// IEEE division rounds: by integer long division to 54 significant bits,
/// the last of which, with whether anything is left over, decides the
/// rounding. `denominator` must not be 0.
pub(super) fn ratio_to_f64(numerator: u128, denominator: u128) -> f64 {
    if numerator == 0 {
        return 0.0;
    }
    const TOP: u128 = 1 << 53;
    let mut quotient = numerator / denominator;
    let mut remainder = numerator % denominator;
    let mut exponent: i32 = 0;
    let mut sticky = false;
    let bits = 128 - quotient.leading_zeros();
    if bits > 54 {
        let shift = bits - 54;
        sticky = quotient & ((1u128 << shift) - 1) != 0;
        quotient >>= shift;
        exponent += i32::try_from(shift).unwrap_or(0);
    } else {
        while quotient < TOP {
            // remainder < denominator, so doubling it is compared without
            // overflow as remainder >= denominator - remainder.
            let bit = remainder >= denominator - remainder;
            remainder = if bit {
                remainder - (denominator - remainder)
            } else {
                remainder + remainder
            };
            quotient = (quotient << 1) | u128::from(bit);
            exponent -= 1;
        }
    }
    sticky |= remainder != 0;
    // `quotient` now has 54 bits: 53 for the mantissa and a rounding bit.
    let round = quotient & 1 == 1;
    let mut mantissa = quotient >> 1;
    exponent += 1;
    if round && (sticky || mantissa & 1 == 1) {
        mantissa += 1;
        if mantissa == TOP {
            mantissa >>= 1;
            exponent += 1;
        }
    }
    // Both factors are exact, so the product is the rounded quotient.
    mantissa as f64 * 2f64.powi(exponent)
}

/// `10^power` as an `f64`, exact for every power used here (up to 10^22).
fn power_of_ten(power: u32) -> f64 {
    10f64.powi(power as i32)
}

/// A market's units, from its definition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct MarketUnits {
    /// One price tick in quote lots per base lot.
    pub(super) tick_size_quote_lots: u64,
    /// A base lot is `10^-base_lots_decimals` base units.
    pub(super) base_lots_decimals: i8,
}

impl MarketUnits {
    pub(super) fn of(definition: &MarketDefinition) -> Self {
        Self {
            tick_size_quote_lots: definition.tick_size_quote_lots,
            base_lots_decimals: definition.base_lots_decimals,
        }
    }

    /// A price in USDC per base unit is `price * 10^(6 - d)` quote lots per
    /// base lot.
    pub(super) fn price_shift(self) -> i32 {
        QUOTE_LOT_DECIMALS - i32::from(self.base_lots_decimals)
    }

    /// A book level as whole ticks and lots, and as the `f64`s the shared
    /// level archive holds: those the number text parses to, as every other
    /// venue's levels are read. A level that is not a positive whole number
    /// of ticks and lots is an error: Phoenix sent none in 15,069 images.
    fn level(self, level: &WireLevel<'_>) -> Result<(u64, Level)> {
        let price_text = level.0.get();
        let size_text = level.1.get();
        let price = parse_decimal(price_text)
            .with_context(|| format!("{VENUE} book price {price_text} is not a number"))?;
        let size = parse_decimal(size_text)
            .with_context(|| format!("{VENUE} book size {size_text} is not a number"))?;
        let quote_lots = scaled_units(price, self.price_shift())
            .filter(|lots| lots.is_multiple_of(u128::from(self.tick_size_quote_lots)))
            .with_context(|| {
                format!(
                    "{VENUE} book price {price_text} is off the tick grid ({} quote lots per base lot, base lot decimals {})",
                    self.tick_size_quote_lots, self.base_lots_decimals
                )
            })?;
        let ticks = u64::try_from(quote_lots / u128::from(self.tick_size_quote_lots))
            .with_context(|| format!("{VENUE} book price {price_text} is too large"))?;
        let lots = scaled_units(size, i32::from(self.base_lots_decimals)).with_context(|| {
            format!(
                "{VENUE} book size {size_text} is not a whole number of lots (base lot decimals {})",
                self.base_lots_decimals
            )
        })?;
        ensure!(
            ticks > 0 && lots > 0,
            "{VENUE} book level [{price_text},{size_text}] is not positive"
        );
        Ok((
            ticks,
            Level {
                price: price_text.parse().context("book price")?,
                size: size_text.parse().context("book size")?,
            },
        ))
    }

    /// A trade's price in USDC per base unit, `quote_lots * 10^-6 /
    /// (base_lots * 10^-d)`, correctly rounded, so a trade on a tick equals
    /// the `f64` of that tick's text. Up to `f64`'s exact integers it is one
    /// division of two exact `f64`s; past them (a kBONK trade of about $17M)
    /// the same correctly rounded value comes from integer long division.
    /// `None` only for a zero `base_lots` or a ratio past `u128`.
    fn trade_price(self, base_lots: u64, quote_lots: u64) -> Option<f64> {
        const EXACT: u128 = 1 << 53;
        let shift = self.price_shift();
        let (numerator, denominator) = if shift >= 0 {
            (
                u128::from(quote_lots),
                u128::from(base_lots).checked_mul(10u128.checked_pow(shift.unsigned_abs())?)?,
            )
        } else {
            (
                u128::from(quote_lots).checked_mul(10u128.checked_pow(shift.unsigned_abs())?)?,
                u128::from(base_lots),
            )
        };
        if denominator == 0 {
            return None;
        }
        Some(if numerator <= EXACT && denominator <= EXACT {
            numerator as f64 / denominator as f64
        } else {
            ratio_to_f64(numerator, denominator)
        })
    }

    /// `base_lots * 10^-d` base units.
    fn trade_size(self, base_lots: u64) -> f64 {
        let decimals = i32::from(self.base_lots_decimals);
        if decimals >= 0 {
            base_lots as f64 / power_of_ten(decimals.unsigned_abs())
        } else {
            base_lots as f64 * power_of_ten(decimals.unsigned_abs())
        }
    }
}

/// A book image ready for the archive and the live stream.
#[derive(Debug, PartialEq)]
pub(super) enum NormalizedBook {
    Valid {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    /// The best bid is above the best ask, in ticks.
    Crossed {
        best_bid: f64,
        best_ask: f64,
    },
}

/// Check an `l2Book` image level by level: every level on the grid and
/// positive, bids strictly descending and asks strictly ascending. Any
/// breach is an error, on which the caller records an empty book for that
/// market. A crossed image is returned as such, for the caller to unseed
/// on; a locked one (best bid equal to best ask) is kept, as PENDLELOB
/// keeps one.
pub(super) fn normalize_book(book: &WireBook<'_>, units: MarketUnits) -> Result<NormalizedBook> {
    let (bids, best_bid) = normalize_side(&book.bids, units, Side::Buy)?;
    let (asks, best_ask) = normalize_side(&book.asks, units, Side::Sell)?;
    if let (Some(bid), Some(ask)) = (best_bid, best_ask)
        && bid > ask
    {
        return Ok(NormalizedBook::Crossed {
            best_bid: bids[0].price,
            best_ask: asks[0].price,
        });
    }
    Ok(NormalizedBook::Valid { bids, asks })
}

fn normalize_side(
    levels: &[WireLevel<'_>],
    units: MarketUnits,
    side: Side,
) -> Result<(Vec<Level>, Option<u64>)> {
    let mut out = Vec::with_capacity(levels.len());
    let mut best = None;
    let mut previous: Option<u64> = None;
    for wire in levels {
        let (ticks, level) = units.level(wire)?;
        if let Some(previous) = previous {
            let ordered = match side {
                Side::Buy => ticks < previous,
                Side::Sell => ticks > previous,
            };
            ensure!(
                ordered,
                "{VENUE} {} are not strictly {} at {}",
                if side == Side::Buy { "bids" } else { "asks" },
                if side == Side::Buy {
                    "descending"
                } else {
                    "ascending"
                },
                wire.0.get()
            );
        } else {
            best = Some(ticks);
        }
        previous = Some(ticks);
        out.push(level);
    }
    Ok((out, best))
}

/// A venue time in whole seconds, as nanoseconds.
pub(super) fn seconds_to_ns(seconds: WireU64) -> Result<i64> {
    i64::try_from(seconds.0)
        .ok()
        .and_then(|seconds| seconds.checked_mul(1_000_000_000))
        .with_context(|| format!("{VENUE} timestamp {} is out of range", seconds.0))
}

/// `(slot, slotIndex)`: the order Phoenix gives a market's events. A trade
/// always has both (the SDK's `TradeEvent.slot_index: u32` is required);
/// a book image may lack its index ([`BookKey`]).
pub(super) type SlotKey = (u64, u32);

pub(super) fn slot_key(slot: WireU64, slot_index: WireU64) -> Result<SlotKey> {
    Ok((checked_slot(slot)?, checked_index(slot_index)?))
}

/// A book image's `(slot, slotIndex)`, its index `None` when absent or
/// `null`. An index that is there must fit, as a trade's must.
pub(super) fn book_key(slot: WireU64, slot_index: Option<WireU64>) -> Result<BookKey> {
    Ok((
        checked_slot(slot)?,
        slot_index.map(checked_index).transpose()?,
    ))
}

// The archive holds the slot as an Avro long and the index as an int.
fn checked_slot(slot: WireU64) -> Result<u64> {
    ensure!(
        i64::try_from(slot.0).is_ok(),
        "{VENUE} slot {} is out of range",
        slot.0
    );
    Ok(slot.0)
}

fn checked_index(slot_index: WireU64) -> Result<u32> {
    u32::try_from(slot_index.0)
        .ok()
        .filter(|index| i32::try_from(*index).is_ok())
        .with_context(|| format!("{VENUE} slotIndex {} is out of range", slot_index.0))
}

/// Phoenix's trade fields beyond side, price, size and trade ID, archived
/// after `tradeId`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PhoenixTradeExtra {
    pub(super) trade_sequence_number: i64,
    pub(super) num_fills: i32,
    pub(super) taker: String,
    pub(super) base_lots: i64,
    pub(super) quote_lots: i64,
    pub(super) fee_in_quote_lots: i64,
    pub(super) builder_fee: Option<BuilderFee>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BuilderFee {
    pub(super) authority: String,
    pub(super) fee_in_quote_lots: i64,
    pub(super) trade_event_index: Option<i32>,
}

impl TradeExtra for PhoenixTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        let (authority, fee, index) = match self.builder_fee {
            Some(fee) => (
                Value::Union(1, Box::new(Value::String(fee.authority))),
                Value::Union(1, Box::new(Value::Long(fee.fee_in_quote_lots))),
                match fee.trade_event_index {
                    Some(index) => Value::Union(1, Box::new(Value::Int(index))),
                    None => Value::Union(0, Box::new(Value::Null)),
                },
            ),
            None => (
                Value::Union(0, Box::new(Value::Null)),
                Value::Union(0, Box::new(Value::Null)),
                Value::Union(0, Box::new(Value::Null)),
            ),
        };
        vec![
            (
                "tradeSequenceNumber".to_owned(),
                Value::Long(self.trade_sequence_number),
            ),
            ("numFills".to_owned(), Value::Int(self.num_fills)),
            ("taker".to_owned(), Value::String(self.taker)),
            ("baseLots".to_owned(), Value::Long(self.base_lots)),
            ("quoteLots".to_owned(), Value::Long(self.quote_lots)),
            (
                "feeInQuoteLots".to_owned(),
                Value::Long(self.fee_in_quote_lots),
            ),
            ("builderAuthority".to_owned(), authority),
            ("builderFeeInQuoteLots".to_owned(), fee),
            ("builderTradeEventIndex".to_owned(), index),
        ]
    }
}

/// A trade ready for the archive and the live stream.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct NormalizedTrade {
    pub(super) key: SlotKey,
    pub(super) timestamp_ns: i64,
    pub(super) sequence: u64,
    pub(super) side: Side,
    pub(super) price: f64,
    pub(super) size: f64,
    pub(super) extra: PhoenixTradeExtra,
}

fn long(value: WireU64, field: &str) -> Result<i64> {
    i64::try_from(value.0)
        .with_context(|| format!("{VENUE} trade {field} {} is too large", value.0))
}

/// The aggressor side of a trade: Phoenix's `side` is the taker's (`bid`
/// bought, `ask` sold).
fn taker_side(side: &str) -> Result<Side> {
    match side {
        "bid" | "Bid" => Ok(Side::Buy),
        "ask" | "Ask" => Ok(Side::Sell),
        other => bail!("{VENUE} trade side {other:?} is neither bid nor ask"),
    }
}

/// Read one trade. Its price is derived from its exact lots and is not
/// checked against the tick: it is a VWAP over `numFills`, and spline fills
/// can print between ticks. A trade with no lots on either side is an error.
pub(super) fn normalize_trade(
    trade: &WireTrade<'_>,
    units: MarketUnits,
) -> Result<NormalizedTrade> {
    let base_lots = trade.base_lots_filled.0;
    let quote_lots = trade.quote_lots_filled.0;
    ensure!(
        base_lots > 0 && quote_lots > 0,
        "{VENUE} trade {} filled {base_lots} base lots for {quote_lots} quote lots",
        trade.trade_sequence_number.0
    );
    let price = units.trade_price(base_lots, quote_lots).with_context(|| {
        format!(
            "{VENUE} trade {} lots are too large to price exactly",
            trade.trade_sequence_number.0
        )
    })?;
    let builder_fee = trade
        .flight_market_fee
        .as_ref()
        .map(|fee| -> Result<BuilderFee> {
            Ok(BuilderFee {
                authority: fee.builder_authority.to_string(),
                fee_in_quote_lots: long(fee.fee_in_quote_lots, "builder fee")?,
                trade_event_index: fee
                    .trade_event_index
                    .map(|index| {
                        i32::try_from(index.0)
                            .with_context(|| format!("{VENUE} tradeEventIndex {}", index.0))
                    })
                    .transpose()?,
            })
        })
        .transpose()?;
    Ok(NormalizedTrade {
        key: slot_key(trade.slot, trade.slot_index)?,
        timestamp_ns: seconds_to_ns(trade.timestamp)?,
        sequence: trade.trade_sequence_number.0,
        side: taker_side(&trade.side)?,
        price,
        size: units.trade_size(base_lots),
        extra: PhoenixTradeExtra {
            trade_sequence_number: long(trade.trade_sequence_number, "sequence number")?,
            num_fills: i32::try_from(trade.num_fills.0)
                .with_context(|| format!("{VENUE} numFills {}", trade.num_fills.0))?,
            taker: trade.taker.to_string(),
            base_lots: long(trade.base_lots_filled, "base lots")?,
            quote_lots: long(trade.quote_lots_filled, "quote lots")?,
            fee_in_quote_lots: long(trade.fee_in_quote_lots, "fee")?,
            builder_fee,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Option<(u128, i32)> {
        parse_decimal(text).map(|value| (value.digits, value.exponent))
    }

    #[test]
    fn decimals_parse_exactly() {
        assert_eq!(decimal("55.71"), Some((5571, -2)));
        assert_eq!(decimal("19.0"), Some((190, -1)));
        assert_eq!(decimal("561592.0"), Some((5615920, -1)));
        assert_eq!(decimal("0"), Some((0, 0)));
        assert_eq!(decimal("1e-5"), Some((1, -5)));
        assert_eq!(decimal("1.2E-5"), Some((12, -6)));
        assert_eq!(decimal("2.5e+3"), Some((25, 2)));
        assert_eq!(decimal("3e2"), Some((3, 2)));
        for bad in [
            "", "-1", "+1", ".5", "1.", "1e", "1e-", "1.2.3", "1,5", " 1", "1 ", "NaN", "inf",
            "0x10",
        ] {
            assert_eq!(decimal(bad), None, "{bad:?}");
        }
        // More digits than a u128 holds.
        assert_eq!(decimal(&"9".repeat(40)), None);
    }

    /// The long division rounds as IEEE division does: equal to one exact
    /// `f64` division wherever both operands are exact, ties to even past
    /// `2^53`, and a kBONK trade worth about $19M priced exactly.
    #[test]
    fn large_ratios_round_correctly() {
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = |bits: u32| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            u128::from(state >> (64 - bits))
        };
        for _ in 0..20_000 {
            let numerator = next(53);
            let denominator = next(53).max(1);
            assert_eq!(
                ratio_to_f64(numerator, denominator).to_bits(),
                (numerator as f64 / denominator as f64).to_bits(),
                "{numerator} / {denominator}"
            );
        }
        let two53 = 1u128 << 53;
        let exact = |value: u128| value as f64;
        // Halfway between two f64s: to the even one.
        assert_eq!(ratio_to_f64(two53 + 1, 1), exact(two53));
        assert_eq!(ratio_to_f64(two53 + 3, 1), exact(two53 + 4));
        assert_eq!(ratio_to_f64((two53 + 1) * 3, 3), exact(two53));
        // Just past halfway: up.
        assert_eq!(
            ratio_to_f64((two53 + 1) * 1_000 + 1, 1_000),
            exact(two53 + 2)
        );
        // Just short of halfway: down.
        assert_eq!(ratio_to_f64((two53 + 1) * 1_000 - 1, 1_000), exact(two53));
        assert_eq!(ratio_to_f64(u128::MAX, 1), 2f64.powi(128));
        assert_eq!(ratio_to_f64(1, 3), 1.0 / 3.0);
        assert_eq!(ratio_to_f64(0, 7), 0.0);

        // kBONK (base lot 100 kBONK, shift 8): 10^8 lots at 0.001918 is
        // 1.918e13 quote lots over a denominator of 10^16, past 2^53.
        let kbonk = MarketUnits {
            tick_size_quote_lots: 100,
            base_lots_decimals: -2,
        };
        assert_eq!(
            kbonk.trade_price(100_000_000, 19_180_000_000_000),
            Some(0.001918)
        );
        // Off the tick (a VWAP), it is the nearest f64 all the same.
        let price = kbonk.trade_price(100_000_003, 19_180_000_123_457).unwrap();
        assert_eq!(
            price,
            ratio_to_f64(19_180_000_123_457, 100_000_003 * 100_000_000)
        );
        assert!((price - 0.001_918).abs() < 1e-9, "{price}");
        assert_eq!(kbonk.trade_price(0, 1), None);
    }

    #[test]
    fn scaling_keeps_whole_numbers_only() {
        let value = |text| parse_decimal(text).unwrap();
        assert_eq!(scaled_units(value("55.71"), 4), Some(557_100));
        assert_eq!(scaled_units(value("55.71"), 1), None);
        assert_eq!(scaled_units(value("0.000012"), 8), Some(1_200));
        assert_eq!(scaled_units(value("1.2e-5"), 8), Some(1_200));
        assert_eq!(scaled_units(value("300"), -2), Some(3));
        assert_eq!(scaled_units(value("350"), -2), None);
        assert_eq!(scaled_units(value("0"), -50), Some(0));
        assert_eq!(scaled_units(value("1"), 50), None);
        assert_eq!(scaled_units(value("1"), -50), None);
    }
}
