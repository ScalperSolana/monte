//! Reconcile hourly funding in the live archive against Phoenix settlement data.
//!
//! [`read_hours`] distinguishes observed payments, confirmed zeros and gaps.
//! The `phoenix_funding_check` example runs [`funding::check`] on those hours
//! and prints the comparison with [`funding_report::render`].

pub use super::archive;
mod decimal;
pub mod funding;
pub mod funding_report;
pub mod hourly;
pub mod mark;
pub mod mark_read;
pub mod mark_report;
mod mark_rows;
pub mod ordering;
pub mod ordering_read;
pub use super::funding::hours::{
    Gap, HourRow, Interval, NAMING_LEAD_NS, Read, RowKind, ZERO_MARGIN_NS, from_socket, read_hours,
};
pub use decimal::Exact;

use anyhow::{Result, bail};

/// A UTC time as Unix seconds: `2026-12-21T00:00Z`,
/// `2026-12-21T00:00:00Z`, RFC 3339 or Unix seconds.
pub fn parse_utc(text: &str) -> Result<i64> {
    if let Ok(seconds) = text.parse::<i64>() {
        return Ok(seconds);
    }
    if let Ok(at) = chrono::DateTime::parse_from_rfc3339(text) {
        return Ok(at.timestamp());
    }
    for format in ["%Y-%m-%dT%H:%MZ", "%Y-%m-%dT%H:%M:%SZ"] {
        if let Ok(at) = chrono::NaiveDateTime::parse_from_str(text, format) {
            return Ok(at.and_utc().timestamp());
        }
    }
    bail!("{text} is not a UTC time such as 2026-12-21T00:00Z")
}

#[cfg(test)]
mod archive_tests;
#[cfg(test)]
mod funding_tests;
#[cfg(test)]
mod funding_window_tests;

#[cfg(test)]
mod mark_read_tests;
#[cfg(test)]
mod mark_tests;
#[cfg(test)]
mod ordering_tests;
