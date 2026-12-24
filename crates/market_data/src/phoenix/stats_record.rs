//! `marketStatsV2` frames and REST anchors: each market's funding and mark
//! rows, held for the read's release.

use super::super::funding::{self, RowKind, StatsEntry, WireMarketStats};
use super::super::mark::{BEHIND_LAST, MarkSeen, PAST_FRAME};
use super::super::parse::excerpt;
use super::super::stats_coverage::{self, Accept};
use super::super::stats_values::{Field, UnreadableEntry};
use super::super::stream_health::back;
use super::super::worth_logging;
use super::App;
use crate::recorder_common::now_timestamp_ns;
use anyhow::Result;
use monte_venues::phoenix::VENUE;
use tokio::time::Instant;

impl App {
    /// Write one `marketStatsV2` frame's funding and mark rows. A frame
    /// that cannot be read (not JSON, or not a stats frame's shape) is
    /// counted and logged, and every market's next frame writes no step. Its
    /// entries are read one at a time: one that cannot be read is counted
    /// and logged, and only its own market's next frame writes no step (an
    /// entry that names no market breaks no chain, as an entry that never
    /// came does not, and neither does one from a stream its market's
    /// funding is not taken from). Each entry's mark is read before its
    /// funding and apart from it: an entry without a funding counter, or
    /// whose funding cannot be read, still writes its mark, and a mark that
    /// cannot be read leaves the funding alone. A malformed value is null on
    /// the rows (see `stats_values`), and counted once for an entry that
    /// writes or would write a row: one in mark order, or taken for
    /// funding. A copy that writes nothing (out of mark order, on a stream
    /// funding ignores) is not counted, and nor is the same entry seen again
    /// on a second stream. A mark refused for its `markPriceSlot` (past its
    /// frame's slot, or stale) is no funding step's settlement mark either.
    /// The stats stream filter applies to funding only. An entry taken for funding (from its market's own
    /// stream, read, in order and not a duplicate) refreshes funding health.
    pub(super) fn record_stats(&mut self, text: &str, received_ns: i64) {
        self.record_stats_at(text, received_ns, Instant::now());
    }

    /// [`Self::record_stats`], its clocks read at `now`.
    pub(super) fn record_stats_at(&mut self, text: &str, received_ns: i64, now: Instant) {
        let stats = match funding::parse_stats(text) {
            Ok(stats) => stats,
            Err(err) => {
                self.bad_stats += 1;
                self.stats_reads.unreadable_frames += 1;
                if worth_logging(self.stats_reads.unreadable_frames) {
                    eprintln!(
                        "{VENUE} funding: skipped a marketStatsV2 frame ({} so far): {err:#}: {}",
                        self.stats_reads.unreadable_frames,
                        excerpt(text)
                    );
                }
                for market in &mut self.markets {
                    if market.tracker.has_chain() {
                        market.health.gap("unreadable frame");
                    }
                    market.tracker.break_chain();
                }
                return;
            }
        };
        let segment_start = self.segment_start(received_ns);
        let tag = stats.symbols.and_then(stats_coverage::stream_tag);
        for wire in stats.entries() {
            let wire = match wire {
                Ok(wire) => wire,
                Err(entry) => {
                    self.skip_unreadable_entry(entry, tag.as_deref());
                    continue;
                }
            };
            let wire = &wire;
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
            let out_of_order = market.mark_tracker.out_of_order;
            let marked = market.mark_tracker.see(
                wire,
                stats.slot,
                stats.slot_index,
                received_ns,
                segment_start,
                market.config.units,
            );
            let copy = matches!(marked, Ok(MarkSeen::Copy { .. }));
            let mark_in_order = market.mark_tracker.out_of_order == out_of_order && !copy;
            let stale_mark = match &marked {
                Ok(MarkSeen::Copy { stale }) => *stale,
                Err(refused) => {
                    refused.field == "markPriceSlot"
                        && [PAST_FRAME, BEHIND_LAST].contains(&refused.reason)
                }
                Ok(_) => false,
            };
            let symbol = market.config.venue_symbol.as_str();
            match marked {
                Ok(MarkSeen::Valid {
                    row,
                    mark_price_slot,
                }) => {
                    market.mark.hold(row);
                    self.last_data = now;
                    let frame_slot = stats.slot.and_then(|slot| i64::try_from(slot.0).ok());
                    for line in market
                        .health
                        .valid_mark(symbol, now, mark_price_slot, frame_slot)
                    {
                        eprintln!("{line}");
                    }
                }
                Ok(MarkSeen::OutOfOrder) => {
                    market
                        .health
                        .reject_mark("mark (slot, slotIndex)", "at or behind the newest taken");
                }
                Ok(MarkSeen::Unmarked) => {
                    market.health.reject_mark("markPrice", "absent");
                }
                // The entry was counted when it first came.
                Ok(MarkSeen::Copy { .. }) => {}
                Err(refused) => {
                    self.bad_marks += 1;
                    let count = market.health.reject_mark(refused.field, refused.reason);
                    let error = &refused.error;
                    if let Some(line) = self.warnings.note(
                        (symbol, refused.field, refused.reason),
                        now,
                        || {
                            format!(
                                "{VENUE} mark: skipped {symbol}'s marketStatsV2 entry ({} of its {} {}; repeats are summarized): {error:#}",
                                count, refused.field, refused.reason
                            )
                        },
                    ) {
                        eprintln!("{line}");
                    }
                }
            }
            // An entry from another stream than its market's own is
            // ignored for funding; one taken covers a market its
            // subscription had not.
            if let Some(coverage) = self.stats.as_mut() {
                if let Accept::Ignore(line) = coverage.accepts(&wire.symbol, tag.as_deref()) {
                    line.into_iter().for_each(|line| eprintln!("{line}"));
                    if mark_in_order {
                        self.count_malformed(index, wire, now);
                    }
                    continue;
                }
                if let Some(change) = coverage.on_entry(&wire.symbol, tag.as_deref(), now) {
                    self.apply_stats_changes(vec![change]);
                }
            }
            let market = &mut self.markets[index];
            market.health.arrival_tag.clone_from(&tag);
            if let Some(spell) = market.health.arrival.refresh(now, "an entry taken") {
                eprintln!(
                    "{}",
                    back(
                        &market.config.venue_symbol,
                        "stats arrival",
                        spell,
                        &format!(
                            "an entry taken from the stream for {}",
                            tag.as_deref().unwrap_or("no tag")
                        )
                    )
                );
            }
            let stalls = market.tracker.stalls();
            let stepped_back = market.tracker.stepped_back();
            let conflicts = market.tracker.conflicts();
            let duplicates = market.tracker.duplicates();
            let [unslotted, unindexed, _] = market.tracker.unkeyed();
            let had_chain = market.tracker.has_chain();
            let rows = StatsEntry::read(wire, stats.slot, stats.slot_index)
                .map(|mut entry| {
                    if stale_mark {
                        entry.mark_price = None;
                        entry.mark_price_slot = None;
                    }
                    entry
                })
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
            if market.tracker.stalls() > stalls {
                market.health.gap("a stall over 30s");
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
            if skipped > stepped_back {
                market
                    .health
                    .reject_funding("funding (slot, slotIndex)", "behind the newest taken");
            }
            if skipped > stepped_back && worth_logging(skipped) {
                eprintln!(
                    "{VENUE} funding: skipped {}'s marketStatsV2 entry at (slot, slotIndex) {key}, behind the last one ({skipped} so far)",
                    market.config.venue_symbol
                );
            }
            let conflicted = market.tracker.conflicts();
            if conflicted > conflicts {
                market.health.reject_funding(
                    "funding (slot, slotIndex)",
                    "the same key with another counter",
                );
                market.health.gap("a conflicting counter");
            }
            if conflicted > conflicts && worth_logging(conflicted) {
                eprintln!(
                    "{VENUE} funding: {}'s marketStatsV2 entry at (slot, slotIndex) {key} has a different counter from the last one there; skipped, and the chain starts again ({conflicted} so far)",
                    market.config.venue_symbol
                );
            }
            let taken = rows.is_ok()
                && market.tracker.stepped_back() == stepped_back
                && market.tracker.duplicates() == duplicates
                && market.tracker.conflicts() == conflicts;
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
                    let (field, reason) = funding_rejection(wire);
                    let count = market.health.reject_funding(field, reason);
                    // A gap is a running chain broken: refused counters in a
                    // row break one.
                    if had_chain {
                        market.health.gap("an unreadable counter or entry");
                    }
                    let symbol = market.config.venue_symbol.as_str();
                    if let Some(line) = self.warnings.note((symbol, field, reason), now, || {
                        format!(
                            "{VENUE} funding: skipped {symbol}'s marketStatsV2 entry ({count} of its {field} {reason}; repeats are summarized): {err:#}"
                        )
                    }) {
                        eprintln!("{line}");
                    }
                }
            }
            if taken {
                let market = &mut self.markets[index];
                if let Some(line) = market
                    .health
                    .valid_funding(&market.config.venue_symbol, now)
                {
                    eprintln!("{line}");
                }
            }
            if mark_in_order || (taken && !copy) {
                self.count_malformed(index, wire, now);
            }
            if taken {
                self.last_data = now;
            }
        }
    }

    /// Count and log an entry that could not be read, and break its
    /// market's chain when the entry names one, unless it came from a
    /// stream that market's funding is not taken from (the copy funding
    /// takes is read on its own).
    fn skip_unreadable_entry(&mut self, entry: UnreadableEntry, tag: Option<&str>) {
        self.bad_stats += 1;
        self.stats_reads.unreadable_entries += 1;
        let ignored = entry.symbol.as_deref().is_some_and(|symbol| {
            self.stats
                .as_ref()
                .is_some_and(|coverage| coverage.ignores(symbol, tag))
        });
        let market = entry.symbol.as_deref().and_then(|symbol| {
            self.markets
                .iter_mut()
                .find(|market| market.config.venue_symbol == symbol)
        });
        let named = market.is_some();
        if let Some(market) = market {
            if !ignored {
                if market.tracker.has_chain() {
                    market.health.gap("an unreadable entry");
                }
                market.tracker.break_chain();
                market.health.reject_funding("entry", "unreadable");
            }
        } else {
            self.stats_reads.unnamed_entries += 1;
        }
        if worth_logging(self.stats_reads.unreadable_entries) {
            eprintln!(
                "{VENUE} funding: skipped an unreadable marketStatsV2 entry of {} ({} so far): {}",
                match (&entry.symbol, named) {
                    (Some(symbol), true) if ignored => format!(
                        "{symbol}, from a stream its funding is not taken from, so its chain is kept"
                    ),
                    (Some(symbol), true) => symbol.clone(),
                    (Some(symbol), false) => format!("{symbol:?}, which is not recorded"),
                    (None, _) => "no readable market".to_owned(),
                },
                self.stats_reads.unreadable_entries,
                entry.error
            );
        }
    }

    /// Count each malformed value of a recorded market's entry, by field
    /// and reason, and log the first of each market, field and reason (then
    /// a summary of the repeats). A malformed mark is logged and counted
    /// where its row is skipped.
    fn count_malformed(&mut self, index: usize, wire: &WireMarketStats<'_>, now: Instant) {
        for (field, text, reason, count) in self.stats_reads.note_entry(wire) {
            if field == Field::MarkPrice {
                continue;
            }
            let market = &mut self.markets[index];
            market.health.reject(field.name(), reason);
            let symbol = market.config.venue_symbol.as_str();
            if let Some(line) = self.warnings.note((symbol, field.name(), reason), now, || {
                format!(
                    "{VENUE} mark: {symbol}'s {} {} is malformed ({reason}), written as null ({count} so far of every market; repeats are summarized)",
                    field.name(),
                    excerpt(text)
                )
            }) {
                eprintln!("{line}");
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

/// The field and reason an entry's funding was refused for: its counter,
/// then its `timestamp`, else its frame's keys or a step past an `i64`.
pub(super) fn funding_rejection(wire: &WireMarketStats<'_>) -> (&'static str, &'static str) {
    if let Some(reason) = wire.counter_problem() {
        return ("cumulativeFundingQuoteLotsPerBaseLot", reason);
    }
    if let Some(reason) = wire.timestamp_problem() {
        return ("timestamp", reason);
    }
    (
        "cumulativeFundingQuoteLotsPerBaseLot",
        "a step past an i64 or a key out of range",
    )
}
