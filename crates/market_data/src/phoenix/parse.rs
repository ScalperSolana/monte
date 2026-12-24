//! Wire primitives for marketStatsV2. Integers can also arrive as strings.
use super::QUOTE_LOT_DECIMALS;
use crate::recorder_common::WsStr;
use monte_venues::phoenix::MarketDefinition;
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use std::fmt;
/// A `subscriptionStatus` ack.
#[derive(Deserialize)]
pub(super) struct WireAck<'a> {
    #[serde(borrow)]
    pub(super) status: WsStr<'a>,
    #[serde(borrow)]
    pub(super) subscription: WireAckSubscription<'a>,
}

/// Phoenix echoes the case-sensitive symbols covered by this request.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireAckSubscription<'a> {
    #[serde(borrow)]
    pub(super) channel: WsStr<'a>,
    #[serde(default, borrow)]
    symbols: Option<Vec<WsStr<'a>>>,
}

impl WireAckSubscription<'_> {
    pub(super) fn symbol_set(&self) -> Option<String> {
        self.symbols.as_ref().map(|symbols| {
            let mut names: Vec<&str> = symbols.iter().map(|symbol| &**symbol).collect();
            names.sort_unstable();
            names.join(",")
        })
    }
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

/// A JSON number's text read exactly: `digits * 10^exponent`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Decimal {
    pub(super) digits: u128,
    pub(super) exponent: i32,
}

impl Decimal {
    /// Whether the number is zero, however it is written (`0`, `0.0`,
    /// `0e5`).
    pub(super) fn is_zero(self) -> bool {
        self.digits == 0
    }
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
            base_lots_decimals: definition.base_lot_decimals,
        }
    }

    /// A price in USDC per base unit is `price * 10^(6 - d)` quote lots per
    /// base lot.
    pub(super) fn price_shift(self) -> i32 {
        i32::from(QUOTE_LOT_DECIMALS) - i32::from(self.base_lots_decimals)
    }
}
