//! Funding rows are rare. Flush each row so a process restart costs
//! at most the rows still waiting for the writer thread. On recovery,
//! break the funding chain before the new stream's first seed.

use super::funding::FundingRow;
use super::stream_writer::{Flush, StreamRow, StreamWriter};
use apache_avro::types::Value;
use std::time::Duration;

/// One market's funding writer, and whether it is degraded.
pub(super) type FundingWriter = StreamWriter<FundingRow>;

impl StreamRow for FundingRow {
    const STREAM: &'static str = "funding";
    const LABEL: &'static str = "PHOENIX funding";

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
