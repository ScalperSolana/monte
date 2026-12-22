use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_venue_events_packets_unseeding_gaps};
use crate::level_events::ArchivedTradeSide;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    // `trades` names the taker's side.
    trade_side: ArchivedTradeSide::Aggressor,
    book_trade_type: None,
    // Every `l2Book` message is a whole book, sent when the book changes:
    // under a second apart on SOL, BTC and ETH, and at most 49.5 s apart on
    // ORCA over 28.4 hours (2026-12-18/19), well inside the seed lookback.
    // A hole between segments (a recorder restart) unseeds the book, and no
    // seed is taken from before one (see `recording_gaps`).
    seeds_from_snapshot: true,
};

pub(crate) struct PhoenixHistoricalSource;

impl PhoenixHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        load_venue_events_packets_unseeding_gaps(
            &ARCHIVE,
            market_data_root,
            "phoenix",
            "PHOENIX",
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}
