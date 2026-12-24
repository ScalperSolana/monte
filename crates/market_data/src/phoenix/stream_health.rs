//! Each market's streams, kept apart: whether its `marketStatsV2` entries
//! arrive, whether its funding counter is valid, whether its mark is valid,
//! and whether each of its writers writes (see `writer_health`). One
//! failing stream never refreshes another, nor makes it look stale.
//!
//! - **Arrival:** the last stats entry taken for the market, by the stream
//!   (subscription tag) it came on: an entry the stream filter ignores (see
//!   `stats_coverage`) is no arrival. The silence retry acts on this.
//! - **Funding validity:** the last entry whose counter was read as an
//!   integer and taken in `(slot, slotIndex)` order. An unchanged counter
//!   in a later frame refreshes it; an exact copy at the same key, a
//!   counter at the same key that differs, one behind the newest, and one
//!   that cannot be read do not. A corrupt value or a break in the chain
//!   (a stall, a conflict, an unreadable entry or frame, a new writer, the
//!   stats covered again) is counted as a gap by its reason; the tracker
//!   then writes a seed that starts a new chain, never a step across it.
//! - **Mark validity:** the last entry with a well-formed mark taken in
//!   order, even when it writes no row (nothing changed). An entry out of
//!   order, a copy of one just seen, without a mark, with a mark that
//!   cannot be read, or whose `markPriceSlot` is past its frame's slot or
//!   behind the last valid one (a stale mark; see `mark`) does not refresh
//!   it. The mark's own source slot is kept apart from the receive
//!   time: the clock of the last time `markPriceSlot` moved forward, and
//!   the frame's slot less the mark's.
//!
//! Each clock is stale once it has not been refreshed for its limit (from
//! the start of the run, if never): the arrival limit is the stats silence
//! limit, and the validity limits are below. A clock that goes stale is
//! logged once, saying whether stats entries still arrive within its limit,
//! and why a value was last refused when one was since its last valid one;
//! one that comes back is logged with the whole time it went without a
//! valid value and what brought it back. Never fatal.
//!
//! Rejected values are counted by field and reason. Their warnings are
//! rate-limited per market, field and reason: the first is logged, then a
//! summary of those since, at most every [`WARN_EVERY`]. A health line for
//! every market is logged every [`HEALTH_EVERY`], and the exit report has
//! one per market.

use monte_venues::phoenix::VENUE;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use tokio::time::{Duration, Instant};

/// How long a market's funding counter may go without a valid observation
/// before its funding is stale: the age past which a counter no longer
/// continues the chain (`funding::STALE_CHAIN_NS`, 30 s). Entries come
/// about once a second, each with the counter.
pub(super) const FUNDING_VALID_FOR: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });

/// How long a market's mark may go without a valid observation, and its
/// `markPriceSlot` without moving forward, before it is stale: the same
/// 30 s. Entries carry a mark about once a second and `markPriceSlot`
/// moves in almost every one.
pub(super) const MARK_VALID_FOR: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });

/// How often the health line is logged.
pub(super) const HEALTH_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 300 });

/// How often a summary of a warning's repeats is logged.
pub(super) const WARN_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 300 });

/// A duration in nanoseconds as seconds with one decimal.
pub(super) fn show_age(ns: i64) -> String {
    let tenths = ns.max(0) / 100_000_000;
    format!("{}.{}s", tenths / 10, tenths % 10)
}

fn show(duration: Duration) -> String {
    show_age(i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX))
}

/// A stale spell that ended: the whole time without a valid value, from
/// the last one (or the run's start), and the part of it past the limit.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Spell {
    pub(super) without: Duration,
    pub(super) past_limit: Duration,
}

/// One validity clock: when it was last refreshed, and its stale spells.
#[derive(Debug)]
pub(super) struct Clock {
    started: Instant,
    last: Option<Instant>,
    /// Since when it has been stale (its last refresh plus its limit),
    /// while it is.
    stale_since: Option<Instant>,
    pub(super) spells: u64,
    /// The longest time without a valid value of the spells that ended
    /// (see [`Clock::longest_by`] for the one still running).
    longest: Duration,
    /// What last brought it back.
    pub(super) recovered: Option<&'static str>,
}

impl Clock {
    fn new(started: Instant) -> Self {
        Self {
            started,
            last: None,
            stale_since: None,
            spells: 0,
            longest: Duration::ZERO,
            recovered: None,
        }
    }

    /// Refreshed at `now`; the spell that ended, when it was stale.
    pub(super) fn refresh(&mut self, now: Instant, why: &'static str) -> Option<Spell> {
        let from = self.last.unwrap_or(self.started);
        self.last = Some(now);
        let since = self.stale_since.take()?;
        let spell = Spell {
            without: now.saturating_duration_since(from),
            past_limit: now.saturating_duration_since(since),
        };
        self.longest = self.longest.max(spell.without);
        self.recovered = Some(why);
        Some(spell)
    }

    /// The time since its last refresh (or the run's start).
    pub(super) fn age(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.last.unwrap_or(self.started))
    }

    /// Whether it has become stale by `now`, against `limit`.
    fn went_stale(&mut self, now: Instant, limit: Duration) -> bool {
        if self.stale_since.is_some() || self.age(now) <= limit {
            return false;
        }
        self.stale_since = Some(self.last.unwrap_or(self.started) + limit);
        self.spells += 1;
        true
    }

    pub(super) fn is_stale(&self) -> bool {
        self.stale_since.is_some()
    }

    /// The longest time without a valid value by `now`: of the spells
    /// that ended, and of the one still running, if it is stale.
    fn longest_by(&self, now: Instant) -> Duration {
        if self.is_stale() {
            self.longest.max(self.age(now))
        } else {
            self.longest
        }
    }

    /// Its age and state in words.
    fn describe(&self, now: Instant) -> String {
        let age = match self.last {
            Some(_) => format!("{} ago", show(self.age(now))),
            None => "never".to_owned(),
        };
        let mut text = if self.is_stale() {
            format!("STALE, last {age}")
        } else {
            format!("last {age}")
        };
        if self.spells > 0 {
            let _ = write!(
                text,
                ", stale {} times, longest without a valid value {}",
                self.spells,
                show(self.longest_by(now))
            );
            if let Some(why) = self.recovered {
                let _ = write!(text, ", last back: {why}");
            }
        }
        text
    }
}

/// One market's arrival, funding and mark clocks, and its rejections.
#[derive(Debug)]
pub(super) struct MarketHealth {
    pub(super) arrival: Clock,
    /// The stream its last entry came on.
    pub(super) arrival_tag: Option<String>,
    pub(super) funding: Clock,
    /// Running chains broken, by reason: a break with no chain running
    /// (the run's first coverage, a second refused counter in a row) is
    /// none.
    pub(super) gaps: BTreeMap<&'static str, u64>,
    pub(super) mark: Clock,
    /// The clock of `markPriceSlot` moving forward.
    pub(super) mark_source: Clock,
    pub(super) mark_price_slot: Option<i64>,
    /// The frame's slot less the mark's, on the last valid mark.
    pub(super) mark_lag_slots: Option<i64>,
    /// Rejected values, by field and reason.
    pub(super) rejected: BTreeMap<(&'static str, &'static str), u64>,
    /// The last rejection of each stream's value, for the stale warning.
    last_funding_rejection: Option<String>,
    last_mark_rejection: Option<String>,
}

impl MarketHealth {
    pub(super) fn new(started: Instant) -> Self {
        Self {
            arrival: Clock::new(started),
            arrival_tag: None,
            funding: Clock::new(started),
            gaps: BTreeMap::new(),
            mark: Clock::new(started),
            mark_source: Clock::new(started),
            mark_price_slot: None,
            mark_lag_slots: None,
            rejected: BTreeMap::new(),
            last_funding_rejection: None,
            last_mark_rejection: None,
        }
    }

    /// Count a rejected value; the count so far.
    pub(super) fn reject(&mut self, field: &'static str, reason: &'static str) -> u64 {
        let count = self.rejected.entry((field, reason)).or_default();
        *count += 1;
        *count
    }

    /// A rejected funding value: counted, and kept for the stale warning.
    pub(super) fn reject_funding(&mut self, field: &'static str, reason: &'static str) -> u64 {
        self.last_funding_rejection = Some(format!("{field} {reason}"));
        self.reject(field, reason)
    }

    /// A rejected mark: counted, and kept for the stale warning.
    pub(super) fn reject_mark(&mut self, field: &'static str, reason: &'static str) -> u64 {
        self.last_mark_rejection = Some(format!("{field} {reason}"));
        self.reject(field, reason)
    }

    /// The chain broke for `reason`.
    pub(super) fn gap(&mut self, reason: &'static str) {
        *self.gaps.entry(reason).or_default() += 1;
    }

    /// A valid counter of `symbol` at `now`; the line to log when it
    /// brought the funding clock back.
    pub(super) fn valid_funding(&mut self, symbol: &str, now: Instant) -> Option<String> {
        self.last_funding_rejection = None;
        let why = "an integer counter in order";
        let spell = self.funding.refresh(now, why)?;
        Some(back(symbol, "funding", spell, why))
    }

    /// A valid mark of `symbol` at `now` with this `markPriceSlot` and
    /// frame slot; the lines to log for the clocks it brought back. The
    /// mark tracker has already refused a stale mark (see `mark`).
    pub(super) fn valid_mark(
        &mut self,
        symbol: &str,
        now: Instant,
        mark_price_slot: Option<i64>,
        frame_slot: Option<i64>,
    ) -> Vec<String> {
        self.last_mark_rejection = None;
        let mut lines = Vec::new();
        if let Some(slot) = mark_price_slot {
            if self.mark_price_slot.is_none_or(|last| slot > last) {
                let why = "markPriceSlot moved forward";
                if let Some(spell) = self.mark_source.refresh(now, why) {
                    lines.push(back(symbol, "mark source", spell, why));
                }
            }
            self.mark_price_slot = Some(slot);
            self.mark_lag_slots = frame_slot.map(|frame| frame - slot);
        }
        let why = "a well-formed mark in order";
        if let Some(spell) = self.mark.refresh(now, why) {
            lines.push(back(symbol, "mark", spell, why));
        }
        lines
    }

    /// The lines to log for clocks that went stale by `now`.
    pub(super) fn check(
        &mut self,
        symbol: &str,
        now: Instant,
        arrival_limit: Duration,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        // Whether entries still arrive is judged against the value's own
        // limit: when they stopped longer ago than that, the stop is the
        // cause, whatever the arrival clock's longer limit says yet.
        let arrival = |limit: Duration| match self.arrival.last {
            Some(_) if self.arrival.age(now) <= limit => format!(
                "while its stats entries arrive (last {} ago)",
                show(self.arrival.age(now))
            ),
            Some(_) => format!(
                "and no stats entry taken for {}",
                show(self.arrival.age(now))
            ),
            None => "and no stats entry taken yet".to_owned(),
        };
        let funding_arrival = arrival(FUNDING_VALID_FOR);
        let mark_arrival = arrival(MARK_VALID_FOR);
        if self.arrival.went_stale(now, arrival_limit) {
            lines.push(format!(
                "{VENUE} health {symbol}: WARNING: no stats entry taken for {} (limit {}); its funding cannot be refreshed",
                show(self.arrival.age(now)),
                show(arrival_limit)
            ));
        }
        if self.funding.went_stale(now, FUNDING_VALID_FOR) {
            lines.push(format!(
                "{VENUE} health {symbol}: WARNING: no valid funding counter for {} (limit {}) {}{}",
                show(self.funding.age(now)),
                show(FUNDING_VALID_FOR),
                funding_arrival,
                self.last_funding_rejection
                    .as_ref()
                    .map_or(String::new(), |last| format!("; last refused: {last}"))
            ));
        }
        if self.mark.went_stale(now, MARK_VALID_FOR) {
            lines.push(format!(
                "{VENUE} health {symbol}: WARNING: no valid mark for {} (limit {}) {}{}",
                show(self.mark.age(now)),
                show(MARK_VALID_FOR),
                mark_arrival,
                self.last_mark_rejection
                    .as_ref()
                    .map_or(String::new(), |last| format!("; last refused: {last}"))
            ));
        }
        if self.mark_source.went_stale(now, MARK_VALID_FOR) {
            lines.push(format!(
                "{VENUE} health {symbol}: WARNING: markPriceSlot has not moved forward for {} (limit {}); last {}",
                show(self.mark_source.age(now)),
                show(MARK_VALID_FOR),
                self.mark_price_slot
                    .map_or_else(|| "none".to_owned(), |slot| slot.to_string())
            ));
        }
        lines
    }

    /// The arrival, funding and mark clocks in words.
    pub(super) fn describe(&self, now: Instant) -> String {
        let mut text = format!(
            "stats arrival {} (stream {})",
            self.arrival.describe(now),
            self.arrival_tag.as_deref().unwrap_or("none")
        );
        let _ = write!(text, "; funding valid {}", self.funding.describe(now));
        if !self.gaps.is_empty() {
            let gaps: Vec<String> = self
                .gaps
                .iter()
                .map(|(reason, count)| format!("{reason} {count}"))
                .collect();
            let _ = write!(text, " (gaps: {})", gaps.join(", "));
        }
        let _ = write!(
            text,
            "; mark valid {}, markPriceSlot {} moved {}",
            self.mark.describe(now),
            self.mark_price_slot
                .map_or_else(|| "none".to_owned(), |slot| slot.to_string()),
            self.mark_source.describe(now),
        );
        if let Some(lag) = self.mark_lag_slots {
            let _ = write!(text, ", {lag} slots behind its frame");
        }
        if !self.rejected.is_empty() {
            let rejected: Vec<String> = self
                .rejected
                .iter()
                .map(|((field, reason), count)| format!("{field} {reason} {count}"))
                .collect();
            let _ = write!(text, "; rejected: {}", rejected.join(", "));
        }
        text
    }
}

/// The line to log when a clock comes back after `spell`.
pub(super) fn back(symbol: &str, what: &str, spell: Spell, why: &str) -> String {
    format!(
        "{VENUE} health {symbol}: {what} valid again after {} without a valid value ({} past its limit): {why}",
        show(spell.without),
        show(spell.past_limit)
    )
}

/// A warning's repeats since it was last logged.
#[derive(Debug)]
struct Repeats {
    count: u64,
    since: Instant,
}

/// Rate-limited warnings, per market, field and reason.
#[derive(Debug, Default)]
pub(super) struct Warnings {
    seen: BTreeMap<(String, &'static str, &'static str), Option<Repeats>>,
}

impl Warnings {
    /// `line` the first time `(symbol, field, reason)` is warned about;
    /// after that `None`, counted for the next summary.
    pub(super) fn note(
        &mut self,
        (symbol, field, reason): (&str, &'static str, &'static str),
        now: Instant,
        line: impl FnOnce() -> String,
    ) -> Option<String> {
        match self.seen.get_mut(&(symbol.to_owned(), field, reason)) {
            None => {
                self.seen.insert((symbol.to_owned(), field, reason), None);
                Some(line())
            }
            Some(repeats) => {
                repeats
                    .get_or_insert(Repeats {
                        count: 0,
                        since: now,
                    })
                    .count += 1;
                None
            }
        }
    }

    /// A summary line for each warning repeated since its last line, at
    /// most every [`WARN_EVERY`].
    pub(super) fn summaries(&mut self, now: Instant) -> Vec<String> {
        let mut lines = Vec::new();
        for ((symbol, field, reason), repeats) in &mut self.seen {
            let due = repeats
                .as_ref()
                .is_some_and(|repeats| now.saturating_duration_since(repeats.since) >= WARN_EVERY);
            if due && let Some(repeats) = repeats.take() {
                lines.push(format!(
                    "{VENUE} {symbol}: {field} {reason}: {} more in the last {}",
                    repeats.count,
                    show(now.saturating_duration_since(repeats.since))
                ));
            }
        }
        lines
    }
}
