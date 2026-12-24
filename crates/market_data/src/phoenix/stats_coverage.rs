//! Where each market's `marketStatsV2` subscription stands, and when to ask
//! again.
//!
//! The recorder sends one `marketStatsV2` subscribe for every market, and
//! Phoenix answers with one ack echoing the markets it took. Each market is
//! tracked on its own:
//!
//! - **Pending:** asked for, no answer yet.
//! - **Subscribed:** an ack named it (in time or late), or its entries
//!   arrived. Its funding is recorded from then on, starting from a new
//!   baseline: the chain is broken when it becomes covered, so its first
//!   frame writes a seed and never a step. A market that has been
//!   uncovered (any of the states below) is covered again only by an
//!   accepted entry: the ack of its retry, or a late ack, proves only that
//!   Phoenix took the request, so it is logged as such and changes neither
//!   its coverage nor its counters until an entry comes.
//! - **Missing:** an ack for its request named other markets, not this one.
//! - **Refused:** an `error` frame or an ack with a status other than
//!   `subscribed` named it (or, naming no market, answered its request).
//! - **Timed out:** its request was not acked within the handshake time.
//! - **Silent:** it was subscribed, then sent no entry for the silence
//!   limit (two minutes; see [`silence`]).
//!
//! A market that is missing, refused, timed out or silent is uncovered: none of its
//! funding rows are written, its REST anchors included, so no hour of it
//! reads as covered. It is asked for again on its own, in a subscribe naming
//! only the uncovered markets (a second subscribe on the open socket works,
//! and re-subscribing a covered market would send its entries twice), after
//! a back-off of 30 s doubling to a cap of 15 minutes. One request is
//! outstanding at a time, and an ack is matched to it by the markets it
//! names. An ack naming a market that is not pending (a late ack) still
//! subscribes it. A market that has gone silent is asked for alone from
//! then on, and its entries are taken only from that request's stream (see
//! [`silence`]).

mod silence;

pub(super) use silence::{Accept, stream_tag};

use super::parse::WireAck;
use super::ws::HANDSHAKE_TIMEOUT;
use monte_venues::phoenix::VENUE;
use tokio::time::{Duration, Instant};

/// The first retry of an uncovered market's subscription; each later one
/// waits twice as long as the one before, up to [`RETRY_CAP`].
const RETRY_FIRST: Duration = if cfg!(test) {
    Duration::from_millis(500)
} else {
    Duration::from_secs(30)
};

/// The longest wait between two retries of one market's subscription, and
/// between two attempts to reopen a failed funding writer.
const RETRY_CAP: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 900 });

/// How often a market whose funding is not recorded is warned about again,
/// for as long as it is not.
pub(super) const ALERT_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 300 });

/// The wait before retry number `retries + 1`: 30 s, 60 s, 120 s, ... up to
/// 15 minutes.
pub(super) fn backoff(retries: u32) -> Duration {
    RETRY_FIRST
        .saturating_mul(1u32 << retries.min(16))
        .min(RETRY_CAP)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StatsState {
    Pending,
    Subscribed,
    Missing,
    Refused,
    TimedOut,
    Silent,
}

impl StatsState {
    fn describe(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Subscribed => "subscribed",
            Self::Missing => "missing from the ack",
            Self::Refused => "refused",
            Self::TimedOut => "not acked in time",
            Self::Silent => "silent",
        }
    }
}

/// What changed for some markets, for the recorder to act on and log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Change {
    /// These markets are now subscribed (`how`: acked, acked late, or their
    /// entries arrived): each one's chain starts again.
    Covered {
        symbols: Vec<String>,
        how: &'static str,
    },
    /// These uncovered markets' request was acked (`how`: acked or acked
    /// late), and nothing is covered by it: each is covered by its first
    /// accepted entry.
    Acked {
        symbols: Vec<String>,
        how: &'static str,
    },
    /// These markets are not: their funding is not recorded until a retry,
    /// due in `retry_in`, or a late ack covers them.
    Uncovered {
        symbols: Vec<String>,
        state: StatsState,
        reason: String,
        retry_in: Duration,
    },
    /// Nothing changes (an ack twice, or naming a market not recorded).
    Noted(String),
}

struct Market {
    symbol: String,
    state: StatsState,
    /// Named by an ack: a second ack is noted.
    acked: bool,
    /// How it was last covered.
    covered_by: Option<&'static str>,
    /// Why it was last uncovered.
    reason: String,
    /// When its current uncovered spell began.
    uncovered_since: Option<Instant>,
    /// Uncovered time before the current spell.
    uncovered_before: Duration,
    retries: u32,
    retry_at: Option<Instant>,
    /// When its last entry was taken, or it was last covered.
    heard_at: Instant,
    /// Covered by an entry, or by the ack of its first request while it had
    /// never been uncovered: an ack of a retry, or a late one, proves
    /// nothing until an entry comes.
    proven: bool,
    /// What its silences did (see [`silence`]).
    silence: silence::MarketSilence,
}

impl Market {
    fn is_covered(&self) -> bool {
        self.state == StatsState::Subscribed && self.proven
    }

    /// Whether it has ever been uncovered: then only an entry covers it.
    fn was_uncovered(&self) -> bool {
        self.uncovered_since.is_some() || !self.uncovered_before.is_zero()
    }

    /// Its state in words, an acked market with no entry yet told apart.
    fn describe(&self) -> &'static str {
        if self.state == StatsState::Subscribed && !self.proven {
            "acked, no entry yet"
        } else {
            self.state.describe()
        }
    }
}

struct Request {
    symbols: Vec<String>,
    sent_at: Instant,
}

/// Every recorded market's `marketStatsV2` subscription.
pub(super) struct StatsCoverage {
    markets: Vec<Market>,
    outstanding: Option<Request>,
    /// Since when no market has been subscribed, once a request was
    /// answered or given up on with none: the recorder ends the run when
    /// this lasts too long, so that a restart subscribes again.
    none_since: Option<Instant>,
    last_alert: Option<Instant>,
    /// How long a subscribed market may send no entry.
    silence_limit: Duration,
    /// When the first subscribe was sent.
    started: Instant,
    /// Streams no market takes entries from any more, to unsubscribe
    /// before the next subscribe is sent.
    unsubscribe: Vec<Vec<String>>,
}

impl StatsCoverage {
    /// One subscribe for every market in `symbols`, sent at `now`.
    pub(super) fn sent(symbols: &[String], now: Instant) -> Self {
        Self {
            markets: symbols
                .iter()
                .map(|symbol| Market {
                    symbol: symbol.clone(),
                    state: StatsState::Pending,
                    acked: false,
                    covered_by: None,
                    reason: String::new(),
                    uncovered_since: None,
                    uncovered_before: Duration::ZERO,
                    retries: 0,
                    retry_at: None,
                    heard_at: now,
                    proven: false,
                    silence: silence::MarketSilence::default(),
                })
                .collect(),
            outstanding: Some(Request {
                symbols: symbols.to_vec(),
                sent_at: now,
            }),
            none_since: None,
            last_alert: None,
            silence_limit: super::config::DEFAULT_STATS_SILENCE,
            started: now,
            unsubscribe: Vec::new(),
        }
    }

    /// The same, with `limit` as the silence limit.
    pub(super) fn silent_after(mut self, limit: Duration) -> Self {
        self.silence_limit = limit;
        self
    }

    fn find(&self, symbol: &str) -> Option<usize> {
        self.markets
            .iter()
            .position(|market| market.symbol == symbol)
    }

    #[cfg(test)]
    pub(super) fn state(&self, symbol: &str) -> Option<StatsState> {
        self.find(symbol).map(|index| self.markets[index].state)
    }

    /// Whether `symbol`'s funding is recorded: its stats are subscribed.
    /// A silent market whose retry is acked is not, until an entry comes.
    pub(super) fn is_covered(&self, symbol: &str) -> bool {
        self.find(symbol)
            .is_some_and(|index| self.markets[index].is_covered())
    }

    /// Whether some market's funding is recorded: subscribed, and acked
    /// before it ever went silent or with an entry taken since.
    pub(super) fn any_covered(&self) -> bool {
        self.markets.iter().any(Market::is_covered)
    }

    /// How long no market has been subscribed, counted from the first
    /// answer (or timeout) that left none.
    pub(super) fn none_covered_for(&self, now: Instant) -> Option<Duration> {
        self.none_since
            .map(|since| now.saturating_duration_since(since))
    }

    /// Subscribe the market at `index`: `by_entry` when one of its entries
    /// was taken, not an ack. Whether it is covered now: by an entry, or by
    /// an ack while it had never been uncovered.
    fn cover(&mut self, index: usize, how: &'static str, now: Instant, by_entry: bool) -> bool {
        let market = &mut self.markets[index];
        market.state = StatsState::Subscribed;
        market.covered_by = Some(how);
        market.retry_at = None;
        market.heard_at = now;
        market.proven = false;
        let covered = by_entry || !market.was_uncovered();
        if covered {
            self.prove(index, now);
        }
        covered
    }

    /// The covered market at `index` has its funding recorded again: its
    /// uncovered spell ends.
    fn prove(&mut self, index: usize, now: Instant) {
        let market = &mut self.markets[index];
        market.proven = true;
        if let Some(since) = market.uncovered_since.take() {
            market.uncovered_before += now.saturating_duration_since(since);
        }
        self.none_since = None;
    }

    /// Mark the markets at `indexes` uncovered.
    fn uncover(
        &mut self,
        indexes: &[usize],
        state: StatsState,
        reason: &str,
        now: Instant,
    ) -> Option<Change> {
        if indexes.is_empty() {
            return None;
        }
        let mut retry_in = Duration::ZERO;
        for &index in indexes {
            let market = &mut self.markets[index];
            market.state = state;
            reason.clone_into(&mut market.reason);
            market.uncovered_since.get_or_insert(now);
            let wait = backoff(market.retries);
            market.retry_at = Some(now + wait);
            retry_in = retry_in.max(wait);
        }
        if !self.any_covered() {
            self.none_since.get_or_insert(now);
        }
        self.last_alert = Some(now);
        Some(Change::Uncovered {
            symbols: indexes
                .iter()
                .map(|&index| self.markets[index].symbol.clone())
                .collect(),
            state,
            reason: reason.to_owned(),
            retry_in,
        })
    }

    /// The pending markets of the outstanding request among `named`, or all
    /// of them when `named` is empty; the request is settled for them.
    fn settle(&mut self, named: &[&str]) -> Vec<usize> {
        let Some(request) = &mut self.outstanding else {
            return Vec::new();
        };
        let (settled, kept): (Vec<String>, Vec<String>) = request
            .symbols
            .drain(..)
            .partition(|symbol| named.is_empty() || named.contains(&symbol.as_str()));
        request.symbols = kept;
        if request.symbols.is_empty() {
            self.outstanding = None;
        }
        settled
            .iter()
            .filter_map(|symbol| self.find(symbol))
            .filter(|&index| self.markets[index].state == StatsState::Pending)
            .collect()
    }

    /// Read a `marketStatsV2` ack.
    pub(super) fn on_ack(&mut self, ack: &WireAck<'_>, now: Instant) -> Vec<Change> {
        let set = ack.subscription.symbol_set().unwrap_or_default();
        let named: Vec<&str> = set.split(',').filter(|name| !name.is_empty()).collect();
        // The answer to an unsubscribe, whatever it names: it proves nothing.
        if &*ack.status == "unsubscribed" {
            return vec![Change::Noted(format!(
                "a marketStatsV2 unsubscribed ack for {set}"
            ))];
        }
        if &*ack.status != "subscribed" {
            let reason = format!("marketStatsV2 subscription status {:?}", &*ack.status);
            return self.refuse(&named, &reason, now).into_iter().collect();
        }
        let mut changes = Vec::new();
        let (known, unknown): (Vec<&str>, Vec<&str>) = named
            .iter()
            .copied()
            .partition(|name| self.find(name).is_some());
        // An ack answers the outstanding request when every recorded market
        // it names was in it (none: it answers with no market).
        let answers = self.outstanding.as_ref().is_some_and(|request| {
            known
                .iter()
                .all(|name| request.symbols.iter().any(|symbol| symbol == name))
        });
        if !unknown.is_empty() {
            changes.push(Change::Noted(format!(
                "a marketStatsV2 ack naming {}, which are not recorded",
                unknown.join(",")
            )));
        }
        let (mut on_time, mut late, mut twice) = (Vec::new(), Vec::new(), Vec::new());
        let (mut awaiting, mut awaiting_late) = (Vec::new(), Vec::new());
        for name in &known {
            let Some(index) = self.find(name) else {
                continue;
            };
            let market = &mut self.markets[index];
            if market.acked && market.state == StatsState::Subscribed {
                twice.push(market.symbol.clone());
                continue;
            }
            market.acked = true;
            if market.state == StatsState::Subscribed {
                // Its entries came first: it is recorded already.
                continue;
            }
            let how = if answers { "acked" } else { "acked late" };
            let covered = self.cover(index, how, now, false);
            let symbol = self.markets[index].symbol.clone();
            match (covered, answers) {
                (true, true) => on_time.push(symbol),
                (true, false) => late.push(symbol),
                (false, true) => awaiting.push(symbol),
                (false, false) => awaiting_late.push(symbol),
            }
        }
        if !twice.is_empty() {
            changes.push(Change::Noted(format!(
                "a second marketStatsV2 ack for {}",
                twice.join(",")
            )));
        }
        if answers {
            // Settle the request for every market it held; those the ack
            // left out are missing.
            let left_out = self.settle(&[]);
            let reason = if known.is_empty() {
                "marketStatsV2 acked with none of the markets asked for".to_owned()
            } else {
                format!("marketStatsV2 acked for {} only", known.join(","))
            };
            changes.extend(self.uncover(&left_out, StatsState::Missing, &reason, now));
        }
        for (symbols, how) in [(on_time, "acked"), (late, "acked late")] {
            if !symbols.is_empty() {
                changes.push(Change::Covered { symbols, how });
            }
        }
        for (symbols, how) in [(awaiting, "acked"), (awaiting_late, "acked late")] {
            if !symbols.is_empty() {
                changes.push(Change::Acked { symbols, how });
            }
        }
        changes
    }

    /// Read an `error` frame echoing a `marketStatsV2` subscribe.
    pub(super) fn on_error(&mut self, text: &str, now: Instant) -> Vec<Change> {
        let echoed: Vec<String> = serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|frame| {
                frame["subscription"]["symbols"].as_array().map(|symbols| {
                    symbols
                        .iter()
                        .filter_map(|symbol| symbol.as_str().map(str::to_owned))
                        .collect()
                })
            })
            .unwrap_or_default();
        let named: Vec<&str> = echoed.iter().map(String::as_str).collect();
        let reason = format!(
            "Phoenix refused the marketStatsV2 subscription: {}",
            super::parse::excerpt(text)
        );
        self.refuse(&named, &reason, now).into_iter().collect()
    }

    /// A refusal: of the markets it names that are not subscribed, or, if it
    /// names none, of the outstanding request's.
    fn refuse(&mut self, named: &[&str], reason: &str, now: Instant) -> Option<Change> {
        let mut indexes = self.settle(named);
        for name in named {
            if let Some(index) = self.find(name)
                && !indexes.contains(&index)
                && self.markets[index].state != StatsState::Subscribed
                && self.markets[index].state != StatsState::Pending
            {
                indexes.push(index);
            }
        }
        if indexes.is_empty() {
            return Some(Change::Noted(format!(
                "{reason}, for no market still awaiting one"
            )));
        }
        self.uncover(&indexes, StatsState::Refused, reason, now)
    }

    /// An entry for `symbol` was taken, from the stream `tag` (see
    /// [`Self::accepts`]). A market that was not subscribed is now: its
    /// stats are flowing. Returned as a change when it had been uncovered,
    /// so its chain starts again; a market whose entries came before its
    /// first ack has nothing to start again. A market whose retry was acked
    /// is covered by this, its first entry since.
    pub(super) fn on_entry(
        &mut self,
        symbol: &str,
        tag: Option<&str>,
        now: Instant,
    ) -> Option<Change> {
        let index = self.find(symbol)?;
        let started = self.started;
        let market = &mut self.markets[index];
        market.heard_at = now;
        if tag.is_some() {
            market.silence.last_tag = tag.map(str::to_owned);
        }
        if market.silence.alone && !market.is_covered() {
            market
                .silence
                .recovered(now.saturating_duration_since(started));
        }
        if market.state == StatsState::Subscribed {
            if market.proven {
                return None;
            }
            let how = "its first entry since the ack arrived";
            market.covered_by = Some(how);
            self.prove(index, now);
            return Some(Change::Covered {
                symbols: vec![symbol.to_owned()],
                how,
            });
        }
        let first_request = market.state == StatsState::Pending
            && market.uncovered_since.is_none()
            && market.uncovered_before.is_zero();
        self.cover(index, "its entries arrived without an ack", now, true);
        (!first_request).then(|| Change::Covered {
            symbols: vec![symbol.to_owned()],
            how: "its entries arrived without an ack",
        })
    }

    /// Give up on an outstanding request past the handshake time, and
    /// return the markets to ask for again now, if any. The caller sends one
    /// subscribe naming exactly those.
    pub(super) fn tick(&mut self, now: Instant) -> (Vec<Change>, Option<Vec<String>>) {
        let mut changes: Vec<Change> = self.check_silence(now).into_iter().collect();
        if let Some(request) = &self.outstanding
            && now.saturating_duration_since(request.sent_at) > HANDSHAKE_TIMEOUT
        {
            let overdue = self.settle(&[]);
            let reason = format!(
                "marketStatsV2 subscription not acked within {}s",
                HANDSHAKE_TIMEOUT.as_secs()
            );
            changes.extend(self.uncover(&overdue, StatsState::TimedOut, &reason, now));
            self.outstanding = None;
        }
        if self.outstanding.is_some() {
            return (changes, None);
        }
        let mut due: Vec<usize> = (0..self.markets.len())
            .filter(|&index| {
                let market = &self.markets[index];
                !matches!(market.state, StatsState::Subscribed | StatsState::Pending)
                    && market.retry_at.is_some_and(|at| at <= now)
            })
            .collect();
        // A market that has gone silent is asked for on its own.
        if let Some(&alone) = due.iter().find(|&&index| self.markets[index].silence.alone) {
            due = vec![alone];
        }
        if due.is_empty() {
            return (changes, None);
        }
        for &index in &due {
            let market = &mut self.markets[index];
            market.state = StatsState::Pending;
            market.retries += 1;
            market.retry_at = None;
            market.acked = false;
        }
        let symbols: Vec<String> = due
            .iter()
            .map(|&index| self.markets[index].symbol.clone())
            .collect();
        self.move_streams(&due);
        self.outstanding = Some(Request {
            symbols: symbols.clone(),
            sent_at: now,
        });
        (changes, Some(symbols))
    }

    /// The warning to repeat while any market is uncovered: at most once
    /// every [`ALERT_EVERY`], counted from the last time one was uncovered.
    pub(super) fn alert(&mut self, now: Instant) -> Option<String> {
        let uncovered: Vec<String> = self
            .markets
            .iter()
            .filter_map(|market| {
                let since = market.uncovered_since?;
                let retry = match (market.state, market.retry_at) {
                    (StatsState::Pending, _) => "a retry awaiting its ack".to_owned(),
                    (StatsState::Subscribed, _) => "its retry acked, no entry yet".to_owned(),
                    (_, Some(at)) => format!(
                        "next retry in {}s",
                        at.saturating_duration_since(now).as_secs()
                    ),
                    _ => "no retry due".to_owned(),
                };
                Some(format!(
                    "{} ({} for {}s: {}; {} retries, {retry})",
                    market.symbol,
                    market.describe(),
                    now.saturating_duration_since(since).as_secs(),
                    market.reason,
                    market.retries
                ))
            })
            .collect();
        if uncovered.is_empty()
            || self
                .last_alert
                .is_some_and(|last| now.saturating_duration_since(last) < ALERT_EVERY)
        {
            return None;
        }
        self.last_alert = Some(now);
        Some(format!(
            "{VENUE} funding: WARNING: still not recorded for {}",
            uncovered.join("; ")
        ))
    }

    /// One line for each market whose stats were not subscribed for some of
    /// the run, for the exit report.
    pub(super) fn report(&self, now: Instant) -> Vec<String> {
        self.markets
            .iter()
            .filter_map(|market| {
                let current = market
                    .uncovered_since
                    .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
                let total = (market.uncovered_before + current).as_secs();
                if market.silence.silences > 0 {
                    return Some(self.silence_report(market, total));
                }
                if market.is_covered() {
                    return (market.retries > 0 || !market.uncovered_before.is_zero()).then(|| {
                        format!(
                            "{VENUE} funding: {}: marketStatsV2 subscribed ({}) after {total}s uncovered and {} retries; no funding was recorded for it before",
                            market.symbol,
                            market.covered_by.unwrap_or("acked"),
                            market.retries
                        )
                    });
                }
                Some(if market.uncovered_since.is_none() {
                    format!(
                        "{VENUE} funding: {}: marketStatsV2 still awaiting its first ack at exit; no funding was recorded for it",
                        market.symbol
                    )
                } else {
                    format!(
                        "{VENUE} funding: {}: marketStatsV2 not subscribed at exit ({}: {}); no funding recorded for its last {total}s, {} retries",
                        market.symbol,
                        market.describe(),
                        market.reason,
                        market.retries
                    )
                })
            })
            .collect()
    }
}
