//! Convert decimal marks to ticks. The exact input text remains in the row.
//! Accept only rounding noise of at most one part in 10^15 of the tick price.
use super::parse::{Decimal, MarketUnits};

/// The significant decimal digits a price keeps through an `f64`: past
/// them, a difference from the tick is float noise.
const NOISE_DIGITS: u32 = f64::DIGITS;

/// A price on the grid: its whole ticks, and whether it was float noise
/// off them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OnGrid {
    pub(super) ticks: u128,
    pub(super) noisy: bool,
}

/// `value`, a price in USDC per base unit, as whole ticks of `units`, or
/// `None` when it is off the grid (by more than float noise) or past what
/// the arithmetic holds. Zero is zero ticks; the caller decides whether a
/// zero price is allowed.
pub(super) fn grid_ticks(value: Decimal, units: MarketUnits) -> Option<OnGrid> {
    let tick = u128::from(units.tick_size_quote_lots);
    if tick == 0 {
        return None;
    }
    // The price in quote lots per base lot is `numerator / unit` ticks.
    let exponent = value.exponent.checked_add(units.price_shift())?;
    let (numerator, unit) = if exponent >= 0 {
        (
            value
                .digits
                .checked_mul(10u128.checked_pow(exponent.unsigned_abs())?)?,
            tick,
        )
    } else {
        (
            value.digits,
            tick.checked_mul(10u128.checked_pow(exponent.unsigned_abs())?)?,
        )
    };
    let below = numerator / unit;
    let remainder = numerator % unit;
    if remainder == 0 {
        return Some(OnGrid {
            ticks: below,
            noisy: false,
        });
    }
    // The nearest tick, and how far the price is from it.
    let (ticks, off) = if remainder >= unit - remainder {
        (below.checked_add(1)?, unit - remainder)
    } else {
        (below, remainder)
    };
    let tick_price = ticks.checked_mul(unit)?;
    (off.checked_mul(10u128.pow(NOISE_DIGITS))? <= tick_price)
        .then_some(OnGrid { ticks, noisy: true })
}
