//! `marketStatsV2` frames and REST anchors: each market's funding and mark
//! rows, held for the read's release.

use super::funding::{self, RowKind, StatsEntry};
use super::stats_coverage::{self, Accept};
use super::{App, worth_logging};
use crate::recorder_common::now_timestamp_ns;
use anyhow::Result;
use monte_venues::phoenix::VENUE;
use tokio::time::Instant;

impl App {
    /// Write one `marketStatsV2` frame's funding and mark rows. A frame
    /// that cannot be read, or a market's entry that cannot, is counted and
    /// logged, and the market's next frame writes no step. Each entry's mark
    /// is read before its funding and apart from it: an entry without a
    /// funding counter, or whose funding cannot be read, still writes its
    /// mark, and a mark that cannot be read leaves the funding alone. The
    /// stats stream filter applies to funding only.
    pub(super) fn record_stats(&mut self, text: &str, received_ns: i64) {
        let stats = match funding::parse_stats(text) {
            Ok(stats) => stats,
            Err(err) => {
                self.bad_stats += 1;
                if worth_logging(self.bad_stats) {
                    eprintln!(
                        "{VENUE} funding: skipped a marketStatsV2 frame ({} so far): {err:#}",
                        self.bad_stats
                    );
                }
                for market in &mut self.markets {
                    market.tracker.break_chain();
                }
                return;
            }
        };
        let segment_start = self.segment_start(received_ns);
        let tag = stats.symbols.and_then(stats_coverage::stream_tag);
        for wire in &stats.stats {
            let Some(index) = self
                .markets
                .iter()
                .position(|market| market.config.venue_symbol == *wire.symbol)
            else {
                self.bad_stats += 1;
                if worth_logging(self.bad_stats) {
                    eprintln!(
                        "{VENUE} funding: marketStatsV2 named {:?}, which is not recorded ({} so far)",
                        &*wire.symbol, self.bad_stats
                    );
                }
                continue;
            };
            // The mark first, whatever stream the entry came from: the
            // order rule already drops a copy the market has taken, and an
            // entry the filter below ignores may be the only copy of its
            // mark on the socket.
            let market = &mut self.markets[index];
            match market.mark_tracker.observe(
                wire,
                stats.slot,
                stats.slot_index,
                received_ns,
                segment_start,
                market.config.units,
            ) {
                Ok(row) => market.mark.hold(row),
                Err(err) => {
                    self.bad_marks += 1;
                    if worth_logging(self.bad_marks) {
                        eprintln!(
                            "{VENUE} mark: skipped {}'s marketStatsV2 entry ({} so far): {err:#}",
                            market.config.venue_symbol, self.bad_marks
                        );
                    }
                }
            }
            // An entry from another stream than its market's own is
            // ignored for funding; one taken covers a market its
            // subscription had not.
            let now = Instant::now();
            if let Some(coverage) = self.stats.as_mut() {
                if let Accept::Ignore(line) = coverage.accepts(&wire.symbol, tag.as_deref()) {
                    line.into_iter().for_each(|line| eprintln!("{line}"));
                    continue;
                }
                if let Some(change) = coverage.on_entry(&wire.symbol, tag.as_deref(), now) {
                    self.apply_stats_changes(vec![change]);
                }
            }
            let market = &mut self.markets[index];
            let stalls = market.tracker.stalls();
            let stepped_back = market.tracker.stepped_back();
            let conflicts = market.tracker.conflicts();
            let [unslotted, unindexed, _] = market.tracker.unkeyed();
            let rows = StatsEntry::read(wire, stats.slot, stats.slot_index)
                .and_then(|entry| market.tracker.on_stats(&entry, received_ns, segment_start));
            let key = funding::ShowStatsKey(stats.slot.map(|s| s.0), stats.slot_index.map(|i| i.0));
            let [now_unslotted, now_unindexed, _] = market.tracker.unkeyed();
            let missing = (now_unslotted - unslotted) + (now_unindexed - unindexed);
            if missing > 0 && worth_logging(now_unslotted + now_unindexed) {
                eprintln!(
                    "{VENUE} funding: {}'s marketStatsV2 entry at {key} came without a slot or slotIndex; taken in the order it came where that leaves its order unknown ({} without a slot, {} without a slotIndex so far)",
                    market.config.venue_symbol, now_unslotted, now_unindexed
                );
            }
            if market.tracker.stalls() > stalls && worth_logging(market.tracker.stalls()) {
                eprintln!(
                    "{VENUE} funding: {}'s marketStatsV2 entry came over {}s after the last; a counter change across the gap is written as a gap ({} so far)",
                    market.config.venue_symbol,
                    funding::STALE_CHAIN_NS / 1_000_000_000,
                    market.tracker.stalls()
                );
            }
            let skipped = market.tracker.stepped_back();
            if skipped > stepped_back && worth_logging(skipped) {
                eprintln!(
                    "{VENUE} funding: skipped {}'s marketStatsV2 entry at (slot, slotIndex) {key}, behind the last one ({skipped} so far)",
                    market.config.venue_symbol
                );
            }
            let conflicted = market.tracker.conflicts();
            if conflicted > conflicts && worth_logging(conflicted) {
                eprintln!(
                    "{VENUE} funding: {}'s marketStatsV2 entry at (slot, slotIndex) {key} has a different counter from the last one there; skipped, and the chain starts again ({conflicted} so far)",
                    market.config.venue_symbol
                );
            }
            match rows {
                Ok(rows) => {
                    if let Some(step) = rows.iter().find(|row| row.kind == RowKind::CumulativeStep)
                        && let Some(steps) = &self.funding_steps
                    {
                        let _ = steps.send(funding::StepSeen {
                            symbol: market.config.venue_symbol.clone(),
                            counter: step.counter,
                        });
                    }
                    market.funding.hold(rows);
                }
                Err(err) => {
                    market.tracker.break_chain();
                    self.bad_stats += 1;
                    if worth_logging(self.bad_stats) {
                        eprintln!(
                            "{VENUE} funding: skipped {}'s marketStatsV2 entry ({} so far): {err:#}",
                            market.config.venue_symbol, self.bad_stats
                        );
                    }
                }
            }
        }
    }

    /// Write an anchor row, stamped when the recorder takes it: the task's
    /// own arrival time could fall in a segment already closed.
    pub(super) fn record_anchor(&mut self, anchor: funding::Anchor) -> Result<()> {
        // An uncovered market writes nothing: an anchor alone must not make
        // its hours look covered.
        if !self
            .stats
            .as_ref()
            .is_some_and(|stats| stats.is_covered(&anchor.symbol))
        {
            self.uncovered_anchors += 1;
            return Ok(());
        }
        let received_ns = now_timestamp_ns()?;
        let segment_start = self.segment_start(received_ns);
        let Some(market) = self
            .markets
            .iter_mut()
            .find(|market| market.config.venue_symbol == anchor.symbol)
        else {
            return Ok(());
        };
        let rows = market.tracker.on_anchor(anchor, received_ns, segment_start);
        market.funding.hold(rows);
        market.funding.release();
        Ok(())
    }
}
