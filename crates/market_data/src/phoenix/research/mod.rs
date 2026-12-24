//! Phoenix funding and mark data for strategies and research, read from the
//! recorder's archive with no lookahead.
//!
//! - [`funding::FundingReader`] reads one market's `phoenix/funding/` rows
//!   by the documented hour rule. [`funding::FundingReader::as_of`] answers
//!   from the rows received by a receive time, and only those; each hour
//!   gives its instrument, interval, status (observed, confirmed zero,
//!   unknown with a reason, unsupported), signed step, settlement mark,
//!   observation time, the earliest time its answer was knowable and its
//!   revision count. Unknown hours are always listed, with the same reason
//!   the archive checker gives. Each market is read on its own receive
//!   clock: one market's rows never change another's answers.
//! - [`pnl::funding_pnl`] applies each payment once to the eligible signed
//!   position in base lots, in exact quote lots and USDC text, and flags
//!   the result incomplete when an hour's settlement or the eligible
//!   position is unknown; [`pnl::funding_pnl_each_hour`] reads each hour
//!   as known a lag after it.
//! - [`mark::MarkReader`] gives the mark at a receive time, fresh, stale or
//!   missing.
//! - [`source::Source`] keeps the live archive apart from any other source:
//!   a reader of the live archive refuses a segment of another.
//!
//! The `phoenix_funding_asof` example writes the hours and the P&L as CSV
//! for Python research. What it does not claim: public data shows no
//! account's settlement, so the eligible position is a declared model.

mod asof;
pub mod funding;
pub mod mark;
pub mod pnl;
pub mod source;

#[cfg(test)]
mod funding_tests;
#[cfg(test)]
mod lookahead_tests;
#[cfg(test)]
mod mark_tests;
#[cfg(test)]
mod missing_segment_tests;
#[cfg(test)]
mod pnl_tests;
#[cfg(test)]
mod source_tests;
