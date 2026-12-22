//! When one market's depth can no longer be taken as current.
//!
//! Phoenix sends a book image only when the book changes, and on its thinnest
//! recorded market (ORCA) re-sends an unchanged one about every 50 s: over
//! 28.4 hours recorded on the US datacenter host (18-19 December) the longest wait
//! between two images was 49.5 s on ORCA and at most 10 s on SOL, BTC and ETH,
//! and the longest wait from a trade to the next image 4.0 s. A trade, an
//! empty `trades` array, an image dropped for stepping back, or a frame of
//! another market says nothing about whether a book is current, and the live
//! runtime's silence limit counts every envelope, trades included. So each
//! market keeps its own clocks, stamped only after a frame is validated:
//!
//! - the last accepted image: one taken in `(slot, slotIndex)` order, with
//!   levels or published as an empty book;
//! - the last valid trade;
//! - the last frame naming the market, accepted or not (the recorder's
//!   `SilenceWatch`, which only warns).
//!
//! A market's book, once seeded, is unseeded when either limit passes:
//!
//! - **No image:** no accepted image for its maximum age
//!   ([`DEFAULT_MAX_AGE`], 120 s: about 2.4 times ORCA's longest quiet
//!   spell);
//! - **A trade with no image:** a valid trade, and no accepted image in the
//!   [`DEFAULT_AFTER_TRADE`] (10 s, 2.5 times the longest measured wait)
//!   since the first trade after the last image.
//!
//! Unseeding is the recorder's existing empty book, archived and published,
//! so live consumers and replay unseed at the same row. The next image with
//! levels seeds the book again. Neither limit stops the recorder or touches
//! another market.

use anyhow::{Context, Result, bail, ensure};
use std::collections::BTreeMap;
use tokio::time::{Duration, Instant};

/// How long a seeded book may go without an accepted image.
pub(super) const DEFAULT_MAX_AGE: Duration = Duration::from_secs(120);

/// How long a trade may go without an accepted image after it.
pub(super) const DEFAULT_AFTER_TRADE: Duration = Duration::from_secs(10);

/// One market's limits; `None` turns a limit off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BookLimits {
    pub(super) max_age: Option<Duration>,
    pub(super) after_trade: Option<Duration>,
}

impl Default for BookLimits {
    fn default() -> Self {
        Self {
            max_age: Some(DEFAULT_MAX_AGE),
            after_trade: Some(DEFAULT_AFTER_TRADE),
        }
    }
}

/// A limit in whole seconds for every market, with per-market overrides:
/// `120`, `ORCA=300`, or `120,ORCA=300,kBONK=0`. Zero turns the limit off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PerMarket {
    default: Option<Duration>,
    overrides: BTreeMap<String, Option<Duration>>,
}

impl PerMarket {
    pub(super) fn all(default: Duration) -> Self {
        Self {
            default: Some(default),
            overrides: BTreeMap::new(),
        }
    }

    /// Read `raw` (the value of `name`), or every market at `default`.
    pub(super) fn parse(name: &str, raw: Option<&str>, default: Duration) -> Result<Self> {
        let mut limits = Self::all(default);
        let Some(raw) = raw else {
            return Ok(limits);
        };
        let seconds = |text: &str| -> Result<Option<Duration>> {
            let seconds: u64 = text
                .trim()
                .parse()
                .with_context(|| format!("{name}: {text:?} is not a whole number of seconds"))?;
            Ok((seconds > 0).then(|| Duration::from_secs(seconds)))
        };
        let mut default_seen = false;
        for entry in raw.split(',') {
            let entry = entry.trim();
            ensure!(!entry.is_empty(), "{name}: empty entry in {raw:?}");
            match entry.split_once('=') {
                Some((symbol, value)) => {
                    let symbol = symbol.trim();
                    ensure!(!symbol.is_empty(), "{name}: no symbol in {entry:?}");
                    if limits
                        .overrides
                        .insert(symbol.to_owned(), seconds(value)?)
                        .is_some()
                    {
                        bail!("{name}: {symbol} is given twice");
                    }
                }
                None => {
                    ensure!(
                        !default_seen,
                        "{name}: more than one value for every market"
                    );
                    default_seen = true;
                    limits.default = seconds(entry)?;
                }
            }
        }
        Ok(limits)
    }

    /// The limit for `symbol`.
    pub(super) fn of(&self, symbol: &str) -> Option<Duration> {
        self.overrides.get(symbol).copied().unwrap_or(self.default)
    }

    /// Overrides that name no recorded market: a typo would otherwise leave
    /// that market on the default.
    pub(super) fn unknown<'a>(&'a self, symbols: &'a [String]) -> Vec<&'a str> {
        self.overrides
            .keys()
            .map(String::as_str)
            .filter(|symbol| !symbols.iter().any(|known| known == symbol))
            .collect()
    }
}

/// Why a market's book was unseeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Expiry {
    /// No accepted image for this long.
    NoImage(Duration),
    /// The first trade since the last image came this long ago.
    TradeWithoutImage(Duration),
}

/// One market's clocks and what its limits have done.
#[derive(Debug)]
pub(super) struct BookFreshness {
    limits: BookLimits,
    /// When the last accepted image came.
    last_image: Option<Instant>,
    /// When the last valid trade came.
    last_trade: Option<Instant>,
    /// The first valid trade since the last accepted image.
    trade_waiting: Option<Instant>,
    /// Whether the last book published for the market had levels.
    seeded: bool,
    /// When a limit unseeded the book, until an image seeds it again.
    expired_at: Option<Instant>,
    /// Whether this run has recorded an event for the market yet.
    pub(super) started: bool,
    /// Books unseeded for want of an image.
    pub(super) no_image: u64,
    /// Books unseeded for a trade no image followed.
    pub(super) trade_without_image: u64,
    /// Books an image seeded again after a limit unseeded them.
    pub(super) restored: u64,
}

impl BookFreshness {
    pub(super) fn new(limits: BookLimits) -> Self {
        Self {
            limits,
            last_image: None,
            last_trade: None,
            trade_waiting: None,
            seeded: false,
            expired_at: None,
            started: false,
            no_image: 0,
            trade_without_image: 0,
            restored: 0,
        }
    }

    pub(super) fn limits(&self) -> BookLimits {
        self.limits
    }

    /// An image was accepted at `now`, published with levels or not. With
    /// levels after a limit unseeded the book: how long it went unseeded.
    pub(super) fn image(&mut self, now: Instant, has_levels: bool) -> Option<Duration> {
        self.last_image = Some(now);
        self.trade_waiting = None;
        self.seeded = has_levels;
        if !has_levels {
            return None;
        }
        let expired_at = self.expired_at.take()?;
        self.restored += 1;
        Some(now.saturating_duration_since(expired_at))
    }

    /// A valid trade was recorded at `now`.
    pub(super) fn trade(&mut self, now: Instant) {
        self.last_trade = Some(now);
        if self.seeded && self.trade_waiting.is_none() {
            self.trade_waiting = Some(now);
        }
    }

    /// When the last valid trade came.
    pub(super) fn last_trade(&self) -> Option<Instant> {
        self.last_trade
    }

    /// Whether a limit has passed at `now` on a seeded book: if so the book
    /// is noted as unseeded, and the caller publishes the empty book.
    pub(super) fn due(&mut self, now: Instant) -> Option<Expiry> {
        if !self.seeded {
            return None;
        }
        let since = |at: Instant| now.saturating_duration_since(at);
        let expiry = if let Some(age) = self.last_image.map(since)
            && self.limits.max_age.is_some_and(|limit| age > limit)
        {
            self.no_image += 1;
            Expiry::NoImage(age)
        } else if let Some(waited) = self.trade_waiting.map(since)
            && self.limits.after_trade.is_some_and(|limit| waited > limit)
        {
            self.trade_without_image += 1;
            Expiry::TradeWithoutImage(waited)
        } else {
            return None;
        };
        self.seeded = false;
        self.trade_waiting = None;
        self.expired_at = Some(now);
        Some(expiry)
    }

    /// Whether a limit unseeded the book and no image has seeded it since.
    pub(super) fn expired(&self) -> bool {
        self.expired_at.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(max_age: u64, after_trade: u64) -> BookLimits {
        let limit = |seconds| (seconds > 0).then(|| Duration::from_secs(seconds));
        BookLimits {
            max_age: limit(max_age),
            after_trade: limit(after_trade),
        }
    }

    #[test]
    fn a_book_never_seeded_never_expires() {
        let start = Instant::now();
        let mut book = BookFreshness::new(limits(120, 10));
        book.trade(start);
        assert_eq!(book.due(start + Duration::from_secs(1_000)), None);
        // An empty book (crossed or with a bad level) does not seed it.
        book.image(start, false);
        book.trade(start);
        assert_eq!(book.due(start + Duration::from_secs(1_000)), None);
    }

    #[test]
    fn no_image_for_the_maximum_age_unseeds_once() {
        let start = Instant::now();
        let at = |seconds: f64| start + Duration::from_secs_f64(seconds);
        let mut book = BookFreshness::new(limits(120, 0));
        assert_eq!(book.image(at(0.0), true), None);
        // ORCA's longest measured quiet spell, and the limit itself.
        assert_eq!(book.due(at(49.5)), None);
        assert_eq!(book.due(at(120.0)), None);
        assert_eq!(
            book.due(at(120.5)),
            Some(Expiry::NoImage(Duration::from_secs_f64(120.5)))
        );
        assert!(book.expired());
        assert_eq!(book.due(at(500.0)), None, "once per stale spell");
        // An image restores it and says for how long it was unseeded.
        assert_eq!(book.image(at(130.5), true), Some(Duration::from_secs(10)));
        assert!(!book.expired());
        assert_eq!((book.no_image, book.restored), (1, 1));
        assert_eq!(book.due(at(250.0)), None);
        assert_eq!(
            book.due(at(251.0)),
            Some(Expiry::NoImage(Duration::from_secs_f64(120.5)))
        );
    }

    #[test]
    fn a_trade_no_image_follows_unseeds_after_its_limit() {
        let start = Instant::now();
        let at = |seconds: f64| start + Duration::from_secs_f64(seconds);
        let mut book = BookFreshness::new(limits(120, 10));
        book.image(at(0.0), true);
        book.trade(at(1.0));
        // Later trades do not move the first one's clock.
        book.trade(at(5.0));
        book.trade(at(10.0));
        assert_eq!(book.due(at(11.0)), None);
        assert_eq!(
            book.due(at(11.5)),
            Some(Expiry::TradeWithoutImage(Duration::from_secs_f64(10.5)))
        );
        assert_eq!(book.trade_without_image, 1);
        assert_eq!(book.last_trade(), Some(at(10.0)));
        // An image answers a trade: the clock starts again with the next.
        book.image(at(12.0), true);
        book.trade(at(13.0));
        book.image(at(17.0), true);
        assert_eq!(book.due(at(30.0)), None);
        // With the limit off only the age is left.
        let mut book = BookFreshness::new(limits(120, 0));
        book.image(at(0.0), true);
        book.trade(at(1.0));
        assert_eq!(book.due(at(100.0)), None);
    }

    #[test]
    fn an_empty_book_after_a_limit_leaves_it_expired() {
        let start = Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        let mut book = BookFreshness::new(limits(5, 0));
        book.image(at(0), true);
        assert!(book.due(at(6)).is_some());
        // A crossed image is no recovery.
        assert_eq!(book.image(at(7), false), None);
        assert!(book.expired());
        assert_eq!(book.image(at(8), true), Some(Duration::from_secs(2)));
    }

    #[test]
    fn limits_read_per_market() {
        let name = "PHOENIX_BOOK_MAX_AGE_SECONDS";
        let parse = |raw| PerMarket::parse(name, raw, DEFAULT_MAX_AGE);
        let secs = |seconds| Some(Duration::from_secs(seconds));
        let unset = parse(None).unwrap();
        assert_eq!((unset.of("SOL"), unset.of("ORCA")), (secs(120), secs(120)));
        let every = parse(Some("90")).unwrap();
        assert_eq!(every.of("SOL"), secs(90));
        let mixed = parse(Some(" 60 , ORCA=300,kBONK=0")).unwrap();
        assert_eq!(
            (mixed.of("SOL"), mixed.of("ORCA"), mixed.of("kBONK")),
            (secs(60), secs(300), None)
        );
        let only = parse(Some("ORCA=300")).unwrap();
        assert_eq!((only.of("SOL"), only.of("ORCA")), (secs(120), secs(300)));
        assert_eq!(parse(Some("0")).unwrap().of("SOL"), None);
        let symbols = ["SOL".to_owned(), "ORCA".to_owned()];
        assert_eq!(mixed.unknown(&symbols), ["kBONK"]);
        for bad in [
            "",
            "abc",
            "-1",
            "1.5",
            "60,90",
            "ORCA=1,ORCA=2",
            "=5",
            "60,",
        ] {
            assert!(parse(Some(bad)).is_err(), "{bad:?}");
        }
    }
}
