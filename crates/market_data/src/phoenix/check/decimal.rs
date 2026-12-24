//! Exact signed decimals, for comparing recorded integers with the decimal
//! text Phoenix's REST answers carry. No floats anywhere.

use std::fmt;

/// `mantissa × 10^exponent`, exactly. Equality is by value: `0.70` equals
/// `0.7`, and every zero equals every other.
#[derive(Clone, Copy, Debug)]
pub struct Exact {
    mantissa: i128,
    exponent: i32,
}

impl Exact {
    /// `mantissa × 10^exponent`.
    pub fn new(mantissa: i128, exponent: i32) -> Self {
        Self { mantissa, exponent }
    }

    /// Decimal text such as `"0.000700000000"`, `"-0.25"` or `"12"`: an
    /// optional `-`, digits, and an optional `.` with digits after it. A
    /// `+`, an exponent, spaces, an empty part or more digits than an
    /// `i128` holds give `None`.
    pub fn parse(text: &str) -> Option<Self> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = match digits.split_once('.') {
            Some((whole, fraction)) => (whole, Some(fraction)),
            None => (digits, None),
        };
        let all_digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if !all_digits(whole) || fraction.is_some_and(|fraction| !all_digits(fraction)) {
            return None;
        }
        let fraction = fraction.unwrap_or("");
        let mut mantissa: i128 = 0;
        for byte in whole.bytes().chain(fraction.bytes()) {
            mantissa = mantissa
                .checked_mul(10)?
                .checked_add(i128::from(byte - b'0'))?;
        }
        let exponent = -i32::try_from(fraction.len()).ok()?;
        Some(Self {
            mantissa: if negative { -mantissa } else { mantissa },
            exponent,
        })
    }

    /// A JSON number's text: [`Self::parse`]'s decimal with an optional
    /// exponent (`5.812e1`, `1E-7`, `2e+3`). `None` for anything else, or an
    /// exponent past an `i32`.
    pub fn parse_number(text: &str) -> Option<Self> {
        let (decimal, power) = match text.find(['e', 'E']) {
            Some(at) => {
                let power = &text[at + 1..];
                if !power
                    .trim_start_matches(['+', '-'])
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                (&text[..at], power.parse::<i32>().ok()?)
            }
            None => (text, 0),
        };
        let value = Self::parse(decimal)?;
        Some(Self::new(
            value.mantissa,
            value.exponent.checked_add(power)?,
        ))
    }

    /// `self / unit` as a fraction of whole numbers, the denominator
    /// positive; `None` for a zero unit or an overflow.
    fn ratio(self, unit: Self) -> Option<(i128, i128)> {
        if unit.mantissa == 0 {
            return None;
        }
        let scale = |mantissa: i128, power: i32| {
            mantissa.checked_mul(10i128.checked_pow(u32::try_from(power).ok()?)?)
        };
        let shift = self.exponent.checked_sub(unit.exponent)?;
        let (numerator, denominator) = if shift >= 0 {
            (scale(self.mantissa, shift)?, unit.mantissa)
        } else {
            (self.mantissa, scale(unit.mantissa, shift.checked_neg()?)?)
        };
        if denominator < 0 {
            Some((numerator.checked_neg()?, denominator.checked_neg()?))
        } else {
            Some((numerator, denominator))
        }
    }

    /// How many whole `unit`s make `self`: `None` when it is not a whole
    /// number of them, or too large to tell.
    pub fn whole_units(self, unit: Self) -> Option<i128> {
        let (numerator, denominator) = self.ratio(unit)?;
        (numerator % denominator == 0).then(|| numerator / denominator)
    }

    /// Whether `self` is `count` whole `unit`s give or take float noise:
    /// within 10^-15 of their value, the digits an `f64` keeps
    /// (`f64::DIGITS`), as the recorder takes a price Phoenix printed a
    /// double or two off its tick (`0.0025997000000000004` at a `0.0000001`
    /// tick is 25,997). Exactly `count` units is within it too.
    pub fn within_noise_of_units(self, unit: Self, count: i128) -> bool {
        let Some((numerator, denominator)) = self.ratio(unit) else {
            return false;
        };
        let Some(whole) = count.checked_mul(denominator) else {
            return false;
        };
        let Some(off) = numerator.checked_sub(whole).map(i128::unsigned_abs) else {
            return false;
        };
        let digits = 10u128.pow(f64::DIGITS);
        off.checked_mul(digits)
            .is_some_and(|scaled| scaled <= whole.unsigned_abs())
    }

    /// `self` in halves of `unit`, rounded half away from zero to the
    /// nearest half: `58.105000000000004` at a `0.01` unit is 11,621.
    pub fn nearest_halves(self, unit: Self) -> Option<i128> {
        let (numerator, denominator) = self.ratio(unit)?;
        round_div(numerator.checked_mul(2)?, denominator)
    }

    /// `self × factor`, or `None` on an overflow.
    pub fn checked_mul(self, factor: i128) -> Option<Self> {
        Some(Self::new(self.mantissa.checked_mul(factor)?, self.exponent))
    }

    /// Half of `self`, exactly.
    pub fn half(self) -> Option<Self> {
        Some(Self::new(
            self.mantissa.checked_mul(5)?,
            self.exponent.checked_sub(1)?,
        ))
    }

    /// USDC per base unit of a value in quote lots per base lot: one quote
    /// lot is `10^-6` USDC and one base lot `10^-base_lots_decimals` base
    /// units, so `value × 10^(base_lots_decimals - 6)`. Exact for any sign
    /// of `base_lots_decimals` (kBONK's is -2).
    pub fn usdc_per_unit(quote_lots_per_base_lot: i128, base_lots_decimals: i32) -> Self {
        Self::new(quote_lots_per_base_lot, base_lots_decimals - 6)
    }

    /// The same value with trailing zeros taken into the exponent, zero as
    /// `0 × 10^0`.
    fn normal(self) -> Self {
        if self.mantissa == 0 {
            return Self::new(0, 0);
        }
        let mut value = self;
        while value.mantissa % 10 == 0 {
            value.mantissa /= 10;
            value.exponent += 1;
        }
        value
    }

    /// `self + other`, or `None` on an overflow.
    pub fn checked_add(self, other: Self) -> Option<Self> {
        let exponent = self.exponent.min(other.exponent);
        let scale = |value: Self| {
            let shift = u32::try_from(value.exponent - exponent).ok()?;
            value.mantissa.checked_mul(10i128.checked_pow(shift)?)
        };
        Some(Self::new(
            scale(self)?.checked_add(scale(other)?)?,
            exponent,
        ))
    }

    pub fn is_zero(self) -> bool {
        self.mantissa == 0
    }
}

impl PartialEq for Exact {
    fn eq(&self, other: &Self) -> bool {
        let (left, right) = (self.normal(), other.normal());
        left.mantissa == right.mantissa && left.exponent == right.exponent
    }
}

impl Eq for Exact {}

impl fmt::Display for Exact {
    /// Plain decimal text, no exponent: `7 × 10^-4` is `0.0007`, `-8 ×
    /// 10^-5` is `-0.00008`, `12 × 10^2` is `1200`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = self.normal();
        let sign = if value.mantissa < 0 { "-" } else { "" };
        let digits = value.mantissa.unsigned_abs().to_string();
        if value.exponent >= 0 {
            let zeros = "0".repeat(value.exponent.unsigned_abs() as usize);
            return write!(f, "{sign}{digits}{zeros}");
        }
        let places = value.exponent.unsigned_abs() as usize;
        if digits.len() > places {
            let (whole, fraction) = digits.split_at(digits.len() - places);
            write!(f, "{sign}{whole}.{fraction}")
        } else {
            let zeros = "0".repeat(places - digits.len());
            write!(f, "{sign}0.{zeros}{digits}")
        }
    }
}

/// `numerator / denominator` rounded half away from zero, or `None` for a
/// zero denominator or an overflow.
pub(super) fn round_div(numerator: i128, denominator: i128) -> Option<i128> {
    if denominator == 0 {
        return None;
    }
    let (numerator, denominator) = if denominator < 0 {
        (numerator.checked_neg()?, denominator.checked_neg()?)
    } else {
        (numerator, denominator)
    };
    let twice = numerator.unsigned_abs().checked_mul(2)?;
    let divisor = denominator.unsigned_abs().checked_mul(2)?;
    let magnitude = twice.checked_add(denominator.unsigned_abs())? / divisor;
    let magnitude = i128::try_from(magnitude).ok()?;
    Some(if numerator < 0 { -magnitude } else { magnitude })
}
