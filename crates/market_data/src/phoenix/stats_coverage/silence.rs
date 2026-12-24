//! A subscribed market whose `marketStatsV2` entries stop while the socket
//! stays open, and how it is asked for again without its entries arriving
//! twice.
//!
//! Phoenix keeps each `marketStatsV2` subscribe as its own stream, and tags
//! every frame with the markets of the subscribe it belongs to (`symbols`,
//! in Phoenix's order). A second subscribe naming a market the first one
//! still carries sends that market's entries twice. An unsubscribe is acked
//! `unsubscribed` whatever it names, and it stops a stream only when it
//! names exactly that stream's markets (in any order): naming one market of
//! a stream that carries others stops nothing (live probe, 20 Dec 2026).
//!
//! So a market with no entry for the silence limit, while it is subscribed,
//! is uncovered as **Silent**: none of its funding rows are written, its
//! anchors included, and the warning repeats. From then on it is asked for
//! alone, after the usual back-off, and never in a subscribe naming other
//! markets. Once that subscribe is sent, the market's entries are taken
//! only from frames tagged with it alone; its entries under any other tag
//! (the stream that went quiet, if it resumes) are ignored and counted.
//! The filter is funding's alone: an ignored entry still writes its mark,
//! by the mark stream's own order rule.
//! Until then, an entry from its old stream covers it again and cancels the
//! retry. A frame with no tag is taken and counted: Phoenix has always
//! tagged them, and dropping them would lose the market's funding unseen.
//!
//! A stream no market takes entries from any more is unsubscribed (its
//! exact markets) just before the subscribe that moves the last one off it:
//! a market's own stream when it is asked for alone a second time (two
//! streams with one tag could not be told apart), and the first, shared
//! stream only once every market on it has moved off. The unsubscribe is
//! best effort; nothing waits for its ack.
//!
//! If every market goes silent (the whole stats stream stopped), each is
//! asked for alone in turn. An ack of such a retry does not count as
//! funding being recorded again, only an entry does, so a server that acks
//! every retry and sends nothing still ends the run after the recorder's
//! funding retry limit, and the restart subscribes on a new socket. The
//! first frame after a market is covered again writes a seed that starts a
//! new chain, so its silent spell reads as a gap, never as a step.

use super::{Change, Market, StatsCoverage, StatsState};
use monte_venues::phoenix::VENUE;
use serde_json::value::RawValue;
use tokio::time::{Duration, Instant};

/// What one market's silences did.
#[derive(Default)]
pub(in crate::phoenix) struct MarketSilence {
    /// It has gone silent: asked for on its own from then on.
    pub(super) alone: bool,
    /// The tag of the stream its entries are taken from, once it has been
    /// asked for alone.
    stream: Option<String>,
    /// The tag of the stream its last entry was taken from.
    pub(super) last_tag: Option<String>,
    pub(super) silences: u64,
    recoveries: u64,
    /// How far into the run it last recovered.
    last_recovered: Option<Duration>,
    /// Its entries ignored for coming from another stream than its own.
    ignored: u64,
    /// Its entries taken from frames with no tag, once it had a stream.
    untagged: u64,
}

impl MarketSilence {
    /// Its first entry after a silence was taken, `at` into the run.
    pub(super) fn recovered(&mut self, at: Duration) {
        self.recoveries += 1;
        self.last_recovered = Some(at);
    }

    /// Whether it takes its entries from the stream `tag`.
    fn takes(&self, tag: &str) -> bool {
        self.stream
            .as_ref()
            .or(self.last_tag.as_ref())
            .map(String::as_str)
            == Some(tag)
    }
}

/// Whether an entry is taken, and what to log if it is not.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::phoenix) enum Accept {
    Take,
    /// Ignored: it came from another stream than the market's own. The
    /// line to log, when worth logging.
    Ignore(Option<String>),
}

/// A frame's `symbols` tag as compared: the markets sorted, comma-joined
/// (Phoenix reorders them). A tag that is not a list of names is no tag.
pub(in crate::phoenix) fn stream_tag(symbols: &RawValue) -> Option<String> {
    let mut names: Vec<String> = serde_json::from_str(symbols.get()).ok()?;
    names.sort_unstable();
    Some(names.join(","))
}

impl StatsCoverage {
    /// Uncover every subscribed market with no entry for the silence limit.
    pub(super) fn check_silence(&mut self, now: Instant) -> Option<Change> {
        let limit = self.silence_limit;
        let quiet = |market: &Market| {
            market.state == StatsState::Subscribed
                && now.saturating_duration_since(market.heard_at) > limit
        };
        let silent: Vec<usize> = (0..self.markets.len())
            .filter(|&index| quiet(&self.markets[index]))
            .collect();
        if silent.is_empty() {
            return None;
        }
        let healthy: Vec<&str> = self
            .markets
            .iter()
            .filter(|market| market.is_covered() && !quiet(market))
            .map(|market| market.symbol.as_str())
            .collect();
        let reason = if healthy.is_empty() {
            format!(
                "no marketStatsV2 entry for {}s, nor for any other market",
                limit.as_secs()
            )
        } else {
            format!(
                "no marketStatsV2 entry for {}s while {} had entries",
                limit.as_secs(),
                healthy.join(",")
            )
        };
        for &index in &silent {
            // Its funding stopped with its last entry.
            let market = &mut self.markets[index];
            market.uncovered_since.get_or_insert(market.heard_at);
            market.silence.alone = true;
            market.silence.silences += 1;
        }
        self.uncover(&silent, StatsState::Silent, &reason, now)
    }

    /// Whether an entry for `symbol` from the stream `tag` would be ignored
    /// by [`Self::accepts`], counting nothing: the market has been asked for
    /// alone and `tag` is another stream's.
    pub(in crate::phoenix) fn ignores(&self, symbol: &str, tag: Option<&str>) -> bool {
        self.find(symbol).is_some_and(|index| {
            matches!(
                (&self.markets[index].silence.stream, tag),
                (Some(own), Some(tag)) if tag != own
            )
        })
    }

    /// Whether an entry for `symbol` from the stream `tag` is taken: always,
    /// unless the market has been asked for alone and `tag` is another
    /// stream's. Called before the entry can cover the market or count as
    /// heard from.
    pub(in crate::phoenix) fn accepts(&mut self, symbol: &str, tag: Option<&str>) -> Accept {
        let Some(index) = self.find(symbol) else {
            return Accept::Take;
        };
        let silence = &mut self.markets[index].silence;
        let Some(own) = &silence.stream else {
            return Accept::Take;
        };
        match tag {
            None => {
                silence.untagged += 1;
                Accept::Take
            }
            Some(tag) if tag == own => Accept::Take,
            Some(tag) => {
                silence.ignored += 1;
                let count = silence.ignored;
                Accept::Ignore(super::super::worth_logging(count).then(|| {
                    format!(
                        "{VENUE} funding: ignored {symbol}'s marketStatsV2 entry from the stream for {tag}: it is taken from its own stream, {own}, only ({count} so far)"
                    )
                }))
            }
        }
    }

    /// The markets at `due` are about to be asked for in one subscribe:
    /// one asked for alone takes its entries from that subscribe's stream
    /// from now on. Each stream no market takes entries from any more is
    /// queued to be unsubscribed first.
    pub(super) fn move_streams(&mut self, due: &[usize]) {
        let mut names: Vec<&str> = due
            .iter()
            .map(|&index| self.markets[index].symbol.as_str())
            .collect();
        names.sort_unstable();
        let tag = names.join(",");
        let mut left = Vec::new();
        for &index in due {
            let silence = &mut self.markets[index].silence;
            if !silence.alone {
                continue;
            }
            left.extend(silence.stream.take().or_else(|| silence.last_tag.clone()));
            silence.stream = Some(tag.clone());
        }
        left.sort_unstable();
        left.dedup();
        for old in left {
            let still_taken = self
                .markets
                .iter()
                .enumerate()
                .any(|(index, market)| !due.contains(&index) && market.silence.takes(&old));
            if !still_taken {
                self.unsubscribe
                    .push(old.split(',').map(str::to_owned).collect());
            }
        }
    }

    /// The streams to unsubscribe before the next subscribe is sent.
    pub(in crate::phoenix) fn take_unsubscribes(&mut self) -> Vec<Vec<String>> {
        std::mem::take(&mut self.unsubscribe)
    }

    /// How many times markets went silent, over the run.
    pub(in crate::phoenix) fn silences(&self) -> u64 {
        self.markets
            .iter()
            .map(|market| market.silence.silences)
            .sum()
    }

    /// The exit report's line for a market that went silent, `total` the
    /// seconds it was uncovered in all.
    pub(super) fn silence_report(&self, market: &Market, total: u64) -> String {
        let silence = &market.silence;
        let recovered = silence.last_recovered.map_or(String::new(), |at| {
            format!(", the last {}s into the run", at.as_secs())
        });
        let at_exit = if market.is_covered() {
            "recorded at exit".to_owned()
        } else {
            format!(
                "not recorded at exit ({}: {})",
                market.describe(),
                market.reason
            )
        };
        format!(
            "{VENUE} funding: {}: marketStatsV2 went silent {} times (no entry for over {}s) and was asked for alone after; {} retries, {} recoveries{recovered}; {total}s uncovered in all; {} of its entries from another stream ignored, {} untagged ones taken; {at_exit}",
            market.symbol,
            silence.silences,
            self.silence_limit.as_secs(),
            market.retries,
            silence.recoveries,
            silence.ignored,
            silence.untagged,
        )
    }
}
