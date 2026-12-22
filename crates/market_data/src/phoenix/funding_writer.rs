//! The funding stream's writer for one market, and what the recorder does
//! when it fails: funding stops for that market, never the book.
//!
//! A failed writer (a write, a flush or a rotation returned an error) is
//! dropped, and the market is degraded: none of its funding rows are written,
//! a warning is repeated every 5 minutes, and the exit report lists it. A
//! fresh writer is opened after a back-off of 30 s doubling to a cap of 15
//! minutes, with its own first file starting when it opens, as after a
//! restart. The market's chain is broken when it opens, so its first row is
//! a seed that does not continue the chain, and the interval with no rows
//! reads as a gap. The market stays degraded until the new writer has
//! written a row. A failure in the run's last release or close is final:
//! it is reported as such, and no new writer is tried.
//!
//! The lifecycle is the side streams' shared one (see [`super::stream_writer`]).

use super::funding::FundingRow;
use super::stream_writer::{Flush, StreamRow, StreamWriter};
use apache_avro::types::Value;
use std::time::Duration;

pub(super) use super::stream_writer::StreamSpec as FundingSpec;
#[cfg(test)]
pub(super) use super::stream_writer::{Checked, FAILING};

/// One market's funding writer, and whether it is degraded.
pub(super) type FundingWriter = StreamWriter<FundingRow>;

impl StreamRow for FundingRow {
    const STREAM: &'static str = "funding";
    const LABEL: &'static str = "PHOENIX funding";

    /// The writer thread flushes each funding row to its file as it
    /// appends it, whatever the timed flush. The stream gets a few rows an
    /// hour, and a killed process would otherwise lose every row since its
    /// segment opened; now it loses at most the rows still queued for that
    /// thread.
    fn flush(_timed: Option<Duration>) -> Flush {
        Flush::EveryRow
    }

    fn received_ns(&self) -> i64 {
        self.received_ns
    }

    fn to_avro(&self) -> Value {
        FundingRow::to_avro(self)
    }
}
