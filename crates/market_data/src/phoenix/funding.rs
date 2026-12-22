//! Phoenix's hourly funding, recorded as the integer counter it settles with.
//!
//! Each Phoenix market keeps a cumulative funding counter, in signed quote
//! lots per base lot, and once an hour Phoenix's crank adds that hour's
//! funding to it. `marketStatsV2` carries the counter as decimal-integer text
//! (`cumulativeFundingQuoteLotsPerBaseLot`) about once a second, with the
//! mark price the hour settles at. The REST market view
//! (`GET /v1/view/exchange/market/{symbol}`) carries the same counter beside
//! `fundingStartIntervalTimestamp`, the only public field that names the
//! hour a step belongs to.
//!
//! The recorder writes a funding row only when something is known that was
//! not before: a seed at the start of every segment, a step when the counter
//! changes between two frames of one connection, and an anchor for each REST
//! response. Phoenix's float forecasts (`currentFundingRate` and the rest)
//! are never read.
//!
//! Funding is secondary to the book: a bad stats frame or a failed REST call
//! is counted, logged and skipped, and never stops the recorder.

use super::parse::{MarketUnits, parse_decimal, scaled_units};
use crate::recorder_common::WsStr;
use anyhow::{Context, Result, bail, ensure};
use monte_venues::phoenix::VENUE;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, sleep_until};

use super::parse::WireU64;
use super::rest_hold::{self, SavedHold};

mod row;
pub(super) use row::{FundingRow, RowKind};
mod stats_order;
pub(super) use stats_order::ShowStatsKey;
use stats_order::StatsKey;
pub(super) use stats_order::{Placed, StatsOrder};

/// How long before the step frame the frame before it may have arrived and
/// still give the settlement mark. Frames come about once a second; a socket
/// stall of 20-29 s was seen on 2026-12-18, after which the frame before the
/// step is not the one Phoenix settled at.
pub(super) const STALE_BEFORE_FRAME_NS: i64 = 5_000_000_000;

/// How long after the frame before it a market's next stats frame still
/// continues its chain. Past this the socket stalled (or the market's stats
/// stopped): a counter change across the gap may hold several hours, so it
/// is written as a gap (a new seed), not as one step.
pub(super) const STALE_CHAIN_NS: i64 = 30_000_000_000;

/// The only funding interval the recorder's hourly schedule and its readers
/// support, in seconds. Phoenix gives 3,600 on every market.
pub(super) const FUNDING_INTERVAL_SECONDS: i32 = 3_600;

/// The REST path of one market's view, `{symbol}` appended.
pub(super) const MARKET_VIEW_PATH: &str = "/v1/view/exchange/market/";

/// A `marketStatsV2` frame. Unknown fields, the float forecasts among them,
/// are skipped unread. `slot` and `slotIndex` may be absent or null (see
/// [`stats_order`]); a present one must still be an unsigned integer.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireStats<'a> {
    #[serde(default)]
    pub(super) slot: Option<WireU64>,
    #[serde(default)]
    pub(super) slot_index: Option<WireU64>,
    /// The markets of the subscription the frame belongs to, in Phoenix's
    /// order: each subscribe is its own stream (see [`super::stats_coverage`]).
    /// Kept raw, so that a tag of another shape never makes the frame
    /// unreadable.
    #[serde(default, borrow)]
    pub(super) symbols: Option<&'a RawValue>,
    #[serde(borrow)]
    pub(super) stats: Vec<WireMarketStats<'a>>,
}

/// One market's entry in a `marketStatsV2` frame.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireMarketStats<'a> {
    #[serde(borrow)]
    pub(super) symbol: WsStr<'a>,
    /// Whole Unix seconds.
    pub(super) timestamp: WireU64,
    #[serde(default, borrow)]
    pub(super) cumulative_funding_quote_lots_per_base_lot: Option<&'a RawValue>,
    #[serde(default, borrow)]
    pub(super) mark_price: Option<&'a RawValue>,
    #[serde(default)]
    pub(super) mark_price_slot: Option<WireU64>,
    #[serde(default, borrow)]
    pub(super) oracle_price: Option<&'a RawValue>,
    /// Read only for the mark stream (see `super::mark`).
    #[serde(default, borrow)]
    pub(super) mid_price: Option<&'a RawValue>,
    /// Read only for the mark stream (see `super::mark`).
    #[serde(default, borrow)]
    pub(super) open_interest: Option<&'a RawValue>,
}

pub(super) fn parse_stats(text: &str) -> Result<WireStats<'_>> {
    serde_json::from_str(text).context("bad marketStatsV2 frame")
}

/// A funding counter from its decimal-integer text: a JSON string such as
/// `"-15331"` (as Phoenix sends it) or a bare JSON integer. Anything else,
/// a fraction, an exponent, a `+`, spaces or a value past `i64`, is refused:
/// the counter is never read through a float.
pub(super) fn parse_counter(raw: &str) -> Result<i64> {
    let text = raw
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(raw);
    let digits = text.strip_prefix('-').unwrap_or(text);
    ensure!(
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()),
        "{VENUE} funding counter {raw} is not a decimal integer"
    );
    text.parse::<i64>()
        .with_context(|| format!("{VENUE} funding counter {raw} does not fit an i64"))
}

/// A price's JSON number text as whole ticks, or `None` when it is not a
/// positive whole number of ticks.
pub(super) fn price_ticks(text: &str, units: MarketUnits) -> Option<i64> {
    let quote_lots = scaled_units(parse_decimal(text)?, units.price_shift())?;
    let tick = u128::from(units.tick_size_quote_lots);
    if tick == 0 || quote_lots == 0 || !quote_lots.is_multiple_of(tick) {
        return None;
    }
    i64::try_from(quote_lots / tick).ok()
}

/// One market's entry of a stats frame, read.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct StatsEntry {
    pub(super) counter: i64,
    pub(super) venue_ns: i64,
    pub(super) slot: Option<i64>,
    pub(super) slot_index: Option<i32>,
    pub(super) mark_price: Option<String>,
    pub(super) mark_price_slot: Option<i64>,
    pub(super) oracle_price: Option<String>,
}

impl StatsEntry {
    pub(super) fn read(
        entry: &WireMarketStats<'_>,
        slot: Option<WireU64>,
        slot_index: Option<WireU64>,
    ) -> Result<Self> {
        let raw = entry
            .cumulative_funding_quote_lots_per_base_lot
            .with_context(|| {
                format!(
                    "{VENUE} {} marketStatsV2 entry has no cumulativeFundingQuoteLotsPerBaseLot",
                    &*entry.symbol
                )
            })?;
        Ok(Self {
            counter: parse_counter(raw.get())?,
            venue_ns: long(entry.timestamp.0, "stats timestamp")?
                .checked_mul(1_000_000_000)
                .context("stats timestamp out of range")?,
            slot: slot.map(|slot| long(slot.0, "stats slot")).transpose()?,
            slot_index: slot_index
                .map(|index| i32::try_from(index.0).context("stats slotIndex out of range"))
                .transpose()?,
            mark_price: entry.mark_price.map(|raw| raw.get().to_owned()),
            mark_price_slot: entry
                .mark_price_slot
                .map(|slot| long(slot.0, "markPriceSlot"))
                .transpose()?,
            oracle_price: entry.oracle_price.map(|raw| raw.get().to_owned()),
        })
    }
}

fn long(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("{VENUE} {field} {value} is out of range"))
}

/// A REST `statsSnapshot`, with the market's funding configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Anchor {
    pub(super) symbol: String,
    pub(super) slot: i64,
    pub(super) slot_index: i32,
    pub(super) funding_start_interval: i64,
    pub(super) counter: i64,
    pub(super) funding_interval_seconds: Option<i32>,
    pub(super) funding_period_seconds: Option<i32>,
    pub(super) max_funding_rate_per_interval: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireMarketView<'a> {
    #[serde(borrow)]
    symbol: WsStr<'a>,
    #[serde(default)]
    funding_interval_seconds: Option<WireU64>,
    #[serde(default)]
    funding_period_seconds: Option<WireU64>,
    #[serde(default)]
    max_funding_rate_per_interval: Option<WireU64>,
    #[serde(borrow)]
    stats_snapshot: WireStatsSnapshot<'a>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireStatsSnapshot<'a> {
    slot: WireU64,
    slot_index: WireU64,
    funding_start_interval_timestamp: WireU64,
    #[serde(borrow)]
    cumulative_funding_rate: &'a RawValue,
}

/// Read a market view response for `symbol`.
pub(super) fn parse_anchor(body: &[u8], symbol: &str) -> Result<Anchor> {
    let view: WireMarketView<'_> =
        serde_json::from_slice(body).context("bad market view response")?;
    ensure!(
        *view.symbol == *symbol,
        "{VENUE} market view for {symbol} names {}",
        &*view.symbol
    );
    let snapshot = &view.stats_snapshot;
    let small = |value: Option<WireU64>, field: &str| -> Result<Option<i32>> {
        value
            .map(|value| {
                i32::try_from(value.0).with_context(|| format!("{field} {} out of range", value.0))
            })
            .transpose()
    };
    Ok(Anchor {
        symbol: symbol.to_owned(),
        slot: long(snapshot.slot.0, "statsSnapshot slot")?,
        slot_index: i32::try_from(snapshot.slot_index.0)
            .context("statsSnapshot slotIndex out of range")?,
        funding_start_interval: long(
            snapshot.funding_start_interval_timestamp.0,
            "fundingStartIntervalTimestamp",
        )?,
        counter: parse_counter(snapshot.cumulative_funding_rate.get())?,
        funding_interval_seconds: small(view.funding_interval_seconds, "fundingIntervalSeconds")?,
        funding_period_seconds: small(view.funding_period_seconds, "fundingPeriodSeconds")?,
        max_funding_rate_per_interval: view
            .max_funding_rate_per_interval
            .map(|value| long(value.0, "maxFundingRatePerInterval"))
            .transpose()?,
    })
}

/// The last stats frame of a market on this connection.
#[derive(Clone, Debug)]
struct LastFrame {
    counter: i64,
    received_ns: i64,
    mark_price: Option<String>,
    mark_price_slot: Option<i64>,
    oracle_price: Option<String>,
}

/// One market's funding state: which rows its next frame or anchor writes.
/// It holds no clock and does no IO; the caller passes each row's receive
/// time and the start of the segment that time falls in.
pub(super) struct FundingTracker {
    symbol: String,
    units: MarketUnits,
    last: Option<LastFrame>,
    /// The newest stats frame's `(slot, slotIndex)` on this connection, and
    /// the frames skipped for stepping back. Kept when the chain breaks: an
    /// unreadable frame does not reorder the socket.
    order: StatsOrder,
    /// The counter of the last entry taken, also kept when the chain
    /// breaks.
    last_key_counter: Option<i64>,
    /// Entries ignored as exact copies of the entry at the newest key.
    duplicates: u64,
    /// Entries at the newest key with a different counter: not written,
    /// and the chain broken.
    conflicts: u64,
    /// The chain broke (an unreadable frame, or one over
    /// [`STALE_CHAIN_NS`] after the last): the next frame writes a seed of
    /// its own counter.
    reseed: bool,
    /// Frames that came over [`STALE_CHAIN_NS`] after the one before.
    stalls: u64,
    seeded_segment: Option<i64>,
    anchor: Option<Anchor>,
}

impl FundingTracker {
    pub(super) fn new(symbol: &str, units: MarketUnits) -> Self {
        Self {
            symbol: symbol.to_owned(),
            units,
            last: None,
            order: StatsOrder::default(),
            last_key_counter: None,
            duplicates: 0,
            conflicts: 0,
            reseed: false,
            stalls: 0,
            seeded_segment: None,
            anchor: None,
        }
    }

    /// How many frames were skipped for stepping back in
    /// `(slot, slotIndex)`.
    pub(super) fn stepped_back(&self) -> u64 {
        self.order.stepped_back
    }

    /// How many frames came without a `slot`, without a `slotIndex`, and
    /// were taken in the order they came because their key could not order
    /// them.
    pub(super) fn unkeyed(&self) -> [u64; 3] {
        let order = &self.order;
        [order.unslotted, order.unindexed, order.unordered]
    }

    /// How many frames came over [`STALE_CHAIN_NS`] after the one before.
    pub(super) fn stalls(&self) -> u64 {
        self.stalls
    }

    /// How many entries were exact copies of the newest one.
    pub(super) fn duplicates(&self) -> u64 {
        self.duplicates
    }

    /// How many entries had the newest one's `(slot, slotIndex)` but not its
    /// counter.
    pub(super) fn conflicts(&self) -> u64 {
        self.conflicts
    }

    /// Forget the last frame, so the next one writes no step but a seed of
    /// its own counter: a frame that could not be read sat between them.
    pub(super) fn break_chain(&mut self) {
        self.last = None;
        self.reseed = true;
    }

    fn row(&self, kind: RowKind, received_ns: i64, counter: i64) -> FundingRow {
        let anchor = self.anchor.as_ref();
        FundingRow {
            kind,
            received_ns,
            venue_ns: None,
            slot: Some(0),
            slot_index: Some(0),
            symbol: self.symbol.clone(),
            counter,
            previous: None,
            step: None,
            funding_start_interval: anchor.map(|anchor| anchor.funding_start_interval),
            settlement_mark_price: None,
            settlement_mark_price_ticks: None,
            settlement_mark_price_slot: None,
            mark_price_after: None,
            oracle_price: None,
            // Every Phoenix tick fits: the definition carries it as a u64
            // of quote lots, 100 on SOL, BTC and ETH and 10 on ORCA.
            tick_size: i64::try_from(self.units.tick_size_quote_lots).unwrap_or(i64::MAX),
            base_lots_decimals: i32::from(self.units.base_lots_decimals),
            funding_interval_seconds: anchor.and_then(|anchor| anchor.funding_interval_seconds),
            funding_period_seconds: anchor.and_then(|anchor| anchor.funding_period_seconds),
            max_funding_rate_per_interval: anchor
                .and_then(|anchor| anchor.max_funding_rate_per_interval),
            chain_continues: None,
        }
    }

    /// The rows one stats entry writes: a seed if it is the first frame of
    /// `segment_start`, then a step if its counter differs from the last
    /// frame's on this connection. The seed holds the counter as the
    /// segment began, the last frame's, so a step in a segment's first frame
    /// still shows on its own `CumulativeStep` row. A step whose subtraction
    /// overflows is an error, and the chain breaks.
    ///
    /// After a break in the chain (an unreadable frame, or this frame coming
    /// over [`STALE_CHAIN_NS`] after the last), the frame writes no step but
    /// a seed of its own counter, so a reader sees any change across the
    /// break as a gap, not as one hour's step.
    ///
    /// A frame whose `(slot, slotIndex)` is below the newest one's writes
    /// nothing and is counted: read in order, it would make a counter that
    /// stepped look like it stepped back and then forward again. One at the
    /// newest one's writes nothing either: an exact copy is counted as a
    /// duplicate (and does not refresh the chain's clock), and a different
    /// counter is counted as a conflict and breaks the chain, since either
    /// may be wrong. A frame whose slot or index is missing, where that
    /// leaves its order unknown, is taken in the order it came (see
    /// [`stats_order`]): it is never a copy, a conflict or a step back.
    pub(super) fn on_stats(
        &mut self,
        entry: &StatsEntry,
        received_ns: i64,
        segment_start: i64,
    ) -> Result<Vec<FundingRow>> {
        let key: StatsKey = (entry.slot, entry.slot_index);
        match self.order.place(key) {
            Placed::Behind => return Ok(Vec::new()),
            Placed::Same => {
                if self.last_key_counter == Some(entry.counter) {
                    self.duplicates += 1;
                } else {
                    self.conflicts += 1;
                    self.break_chain();
                }
                return Ok(Vec::new());
            }
            Placed::After | Placed::Unordered => {}
        }
        // The counter at the key a later frame is compared with: a frame
        // that did not set that key leaves it.
        if self.order.is_key(key) {
            self.last_key_counter = Some(entry.counter);
        }
        if self
            .last
            .as_ref()
            .is_some_and(|last| received_ns.saturating_sub(last.received_ns) > STALE_CHAIN_NS)
        {
            self.stalls += 1;
            self.break_chain();
        }
        let step = match &self.last {
            Some(last) if last.counter != entry.counter => {
                let Some(step) = entry.counter.checked_sub(last.counter) else {
                    let from = last.counter;
                    self.break_chain();
                    bail!(
                        "{VENUE} {} funding counter step from {from} to {} overflows",
                        self.symbol,
                        entry.counter
                    );
                };
                Some((last.clone(), step))
            }
            _ => None,
        };
        let mut rows = Vec::with_capacity(2);
        if self.seeded_segment != Some(segment_start) || self.reseed {
            self.reseed = false;
            let counter = self
                .last
                .as_ref()
                .map_or(entry.counter, |last| last.counter);
            let mut seed = self.row(RowKind::SegmentSeed, received_ns, counter);
            // A seed after a connect or a break starts a new chain; one at a
            // rotation continues the last.
            seed.chain_continues = Some(self.last.is_some());
            seed.venue_ns = Some(entry.venue_ns);
            seed.slot = entry.slot;
            seed.slot_index = entry.slot_index;
            rows.push(seed);
            self.seeded_segment = Some(segment_start);
        }
        if let Some((before, step)) = step {
            let mut row = self.row(RowKind::CumulativeStep, received_ns, entry.counter);
            row.venue_ns = Some(entry.venue_ns);
            row.slot = entry.slot;
            row.slot_index = entry.slot_index;
            row.previous = Some(before.counter);
            row.step = Some(step);
            row.chain_continues = Some(true);
            // Whether REST has moved its interval start by the step's frame
            // is a race, so the step names no interval: the anchors do.
            row.funding_start_interval = None;
            row.mark_price_after = entry.mark_price.clone();
            row.oracle_price = before.oracle_price.clone();
            let fresh = received_ns.saturating_sub(before.received_ns) <= STALE_BEFORE_FRAME_NS;
            if fresh
                && let Some(mark) = &before.mark_price
                && let Some(ticks) = price_ticks(mark, self.units)
            {
                row.settlement_mark_price = Some(mark.clone());
                row.settlement_mark_price_ticks = Some(ticks);
                row.settlement_mark_price_slot = before.mark_price_slot;
            }
            rows.push(row);
        }
        self.last = Some(LastFrame {
            counter: entry.counter,
            received_ns,
            mark_price: entry.mark_price.clone(),
            mark_price_slot: entry.mark_price_slot,
            oracle_price: entry.oracle_price.clone(),
        });
        Ok(rows)
    }

    /// The rows an anchor writes: a seed first if the segment has none yet
    /// and a counter is known from the socket, then the anchor itself.
    pub(super) fn on_anchor(
        &mut self,
        anchor: Anchor,
        received_ns: i64,
        segment_start: i64,
    ) -> Vec<FundingRow> {
        let mut rows = Vec::with_capacity(2);
        if self.seeded_segment != Some(segment_start)
            && let Some(last) = &self.last
        {
            rows.push(self.row(RowKind::SegmentSeed, received_ns, last.counter));
            self.seeded_segment = Some(segment_start);
        }
        let counter = anchor.counter;
        let (slot, slot_index) = (anchor.slot, anchor.slot_index);
        self.anchor = Some(anchor);
        let mut row = self.row(RowKind::IntervalAnchor, received_ns, counter);
        row.slot = Some(slot);
        row.slot_index = Some(slot_index);
        rows.push(row);
        rows
    }
}

/// What the anchor poller has counted, for the recorder's exit report.
#[derive(Default)]
pub(super) struct AnchorCounters {
    /// Requests that failed: timeout, connection, non-200, bad JSON.
    pub(super) failures: AtomicU64,
    /// 429 answers.
    pub(super) rate_limited: AtomicU64,
    /// Chases given up after [`AnchorPolicy::chase_limit`]: after a step,
    /// `fundingStartIntervalTimestamp` never moved; after an hour boundary,
    /// it never reached the new hour.
    pub(super) gave_up: AtomicU64,
    /// Anchors whose market view gave a `fundingIntervalSeconds` other than
    /// [`FUNDING_INTERVAL_SECONDS`].
    pub(super) non_hourly: AtomicU64,
}

/// When the anchor poller fetches.
#[derive(Clone, Copy, Debug)]
pub(super) struct AnchorPolicy {
    /// Between fetches of a market being chased: one whose step has been
    /// seen and whose interval start has not moved yet, or one whose
    /// interval start has not reached the hour that just began.
    pub(super) chase_every: Duration,
    /// How long to chase before giving up.
    pub(super) chase_limit: Duration,
    /// Between fetches of a market otherwise.
    pub(super) heartbeat: Duration,
    /// After a failed fetch that is not being chased.
    pub(super) retry_after_failure: Duration,
    /// After a 429 without a usable `Retry-After`.
    pub(super) default_backoff: Duration,
    /// Between the markets' start-up fetches, so a restart does not send
    /// every request at once.
    pub(super) startup_spacing: Duration,
    /// From the start of one request to the next, across every market, so
    /// a burst of fetches due at once (an hour's boundary, the chases of
    /// steps seen in the same second, the backlog a 429's hold leaves) goes
    /// out spaced. Zero sends each as soon as the one before returns.
    pub(super) request_gap: Duration,
    /// Per request.
    pub(super) request_timeout: Duration,
    /// The funding hour: boundaries fall on its multiples of Unix time.
    pub(super) hour: Duration,
    /// How long after each boundary every market not already showing the
    /// new hour is fetched, and chased until it does. Phoenix's REST moves
    /// the interval start about 1-6 s after the hour.
    pub(super) boundary_offset: Duration,
}

impl Default for AnchorPolicy {
    /// About 4 requests an hour per market: one just after the hour (or the
    /// chase of its step), then the heartbeat at about 15, 30 and 45 minutes
    /// past, every request at least 0.5 s after the last of any market, so
    /// 30 markets' boundary fetches take about 15 s. Tests run the same
    /// schedule a hundred times faster.
    fn default() -> Self {
        let scale =
            |millis: u64| Duration::from_millis(if cfg!(test) { millis / 100 } else { millis });
        Self {
            chase_every: scale(10_000),
            chase_limit: scale(600_000),
            heartbeat: scale(900_000),
            retry_after_failure: scale(60_000),
            default_backoff: scale(30_000),
            startup_spacing: scale(1_000),
            request_gap: scale(500),
            request_timeout: Duration::from_secs(10),
            hour: scale(3_600_000),
            boundary_offset: scale(5_000),
        }
    }
}

/// What ends a chase.
#[derive(Clone, Copy, Debug)]
enum Until {
    /// A step was seen: the interval start differs from this one, the start
    /// known then, if any.
    Moved(Option<i64>),
    /// An hour began: the interval start (Unix seconds) is at least this
    /// boundary (Unix nanoseconds).
    Reached(i64),
}

impl Until {
    fn done(self, start: i64) -> bool {
        match self {
            Self::Moved(from) => from != Some(start),
            Self::Reached(boundary_ns) => start.saturating_mul(1_000_000_000) >= boundary_ns,
        }
    }
}

struct Chase {
    since: Instant,
    until: Until,
}

struct PollState {
    /// Warned that this market's interval is not hourly.
    non_hourly_warned: bool,
    symbol: String,
    due: Instant,
    last_start: Option<i64>,
    /// The counter of the last anchor read.
    last_counter: Option<i64>,
    chase: Option<Chase>,
}

/// A step the socket showed: the market and its counter after the step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct StepSeen {
    pub(super) symbol: String,
    pub(super) counter: i64,
}

/// One market view request's outcome.
pub(super) enum Fetched {
    Anchor(Anchor),
    /// A 429, with its `Retry-After` header as sent, if it sent one.
    RateLimited(Option<String>),
    Failed(String),
}

/// The poller's fetch: each call requests one market's view.
pub(super) type FetchFuture = Pin<Box<dyn Future<Output = Fetched> + Send>>;

/// Fetch market views from `api_url` over HTTP, each request limited to
/// `timeout`.
pub(super) fn http_fetch(
    http: reqwest::Client,
    api_url: String,
    timeout: Duration,
) -> impl FnMut(String) -> FetchFuture + Send {
    move |symbol| {
        let http = http.clone();
        let api_url = api_url.clone();
        Box::pin(async move { fetch_anchor(&http, &api_url, &symbol, timeout).await })
    }
}

pub(super) async fn fetch_anchor(
    http: &reqwest::Client,
    api_url: &str,
    symbol: &str,
    timeout: Duration,
) -> Fetched {
    let url = format!(
        "{}{MARKET_VIEW_PATH}{symbol}",
        api_url.trim_end_matches('/')
    );
    let response = match http.get(&url).timeout(timeout).send().await {
        Ok(response) => response,
        Err(err) => return Fetched::Failed(format!("GET {url}: {err}")),
    };
    let status = response.status();
    if status.as_u16() == 429 {
        let raw = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
        return Fetched::RateLimited(raw);
    }
    if !status.is_success() {
        return Fetched::Failed(format!("GET {url}: HTTP {status}"));
    }
    match response.bytes().await {
        Ok(body) => match parse_anchor(&body, symbol) {
            Ok(anchor) => Fetched::Anchor(anchor),
            Err(err) => Fetched::Failed(format!("GET {url}: {err:#}")),
        },
        Err(err) => Fetched::Failed(format!("GET {url}: {err}")),
    }
}

/// The hour boundaries, read off a wall clock (Unix nanoseconds) and slept
/// for on the monotonic one. Each boundary is placed again from the wall
/// clock, so any drift between the two is undone every hour.
struct Boundaries<C> {
    wall_ns: C,
    hour_ns: i64,
    offset_ns: i64,
    /// The next boundary, Unix nanoseconds.
    next_ns: i64,
    /// When to fetch for it: `offset` after it.
    fire_at: Instant,
}

impl<C: Fn() -> i64> Boundaries<C> {
    fn new(wall_ns: C, policy: &AnchorPolicy) -> Self {
        let nanos = |duration: Duration| i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX);
        let hour_ns = nanos(policy.hour).max(1);
        let offset_ns = nanos(policy.boundary_offset);
        let now = wall_ns();
        let mut boundaries = Self {
            wall_ns,
            hour_ns,
            offset_ns,
            next_ns: 0,
            fire_at: Instant::now(),
        };
        // A start between a boundary and its fetch still fetches for it.
        boundaries.next_ns = boundaries.first_unfetched(now);
        boundaries.fire_at = boundaries.fire_time(now);
        boundaries
    }

    /// The first boundary whose fetch time is not before `wall_now`.
    fn first_unfetched(&self, wall_now: i64) -> i64 {
        let hours = wall_now
            .saturating_sub(self.offset_ns)
            .saturating_sub(1)
            .div_euclid(self.hour_ns);
        (hours + 1).saturating_mul(self.hour_ns)
    }

    fn fire_time(&self, wall_now: i64) -> Instant {
        let wait = self
            .next_ns
            .saturating_add(self.offset_ns)
            .saturating_sub(wall_now);
        Instant::now() + Duration::from_nanos(u64::try_from(wait).unwrap_or(0))
    }

    /// The boundary whose fetch is due, if one is, and the next scheduled.
    fn take_due(&mut self) -> Option<i64> {
        if Instant::now() < self.fire_at {
            return None;
        }
        let now = (self.wall_ns)();
        if now < self.next_ns.saturating_add(self.offset_ns) {
            // The monotonic clock ran ahead of the wall clock: wait for it.
            self.fire_at = self.fire_time(now);
            return None;
        }
        let due = self.next_ns;
        // A wall clock that jumped skips the boundaries it jumped over.
        self.next_ns = self
            .first_unfetched(now)
            .max(due.saturating_add(self.hour_ns));
        self.fire_at = self.fire_time(now);
        Some(due)
    }
}

/// Fetch every market's anchor at start, `startup_spacing` apart, every
/// `heartbeat` after, and every `chase_every` while chasing (giving up after
/// `chase_limit`):
///
/// - after a step `steps` names, from `chase_every` after it until its
///   interval start moves: REST usually still shows the old interval just
///   after the socket's step. A step whose counter the last anchor already
///   showed (REST saw it before the socket did) is not chased;
/// - from `boundary_offset` after each multiple of `hour` on `wall_ns` (Unix
///   nanoseconds), until the interval start reaches that boundary. A market
///   already showing it is not fetched for it, and one already chasing a
///   step is fetched then if its next chase fetch is later. This names a
///   zero-funding hour, which steps no counter.
///
/// `fetch` requests one market's view. Each anchor read goes to `anchors`.
/// Requests go one at a time, each at least `request_gap` after the last
/// began, the market due longest first; a 429 holds every request for its
/// `Retry-After` as [`rest_hold`] reads it (`default_backoff` when it has
/// none it can use, at most 15 minutes, logged when capped), saved to
/// `saved` for a restart, and the hold does not count toward any chase's
/// `chase_limit`. A hold saved before the poller starts (a startup 429, or
/// an earlier run's) is waited out before its first request. Failures and
/// 429s are counted, and logged for the first ten and every thousandth. Phoenix's funding interval is an
/// hour (`fundingIntervalSeconds` 3,600 on every market); an anchor whose
/// view says otherwise (or nothing) is counted, and warned about once per
/// market. It is still recorded with the interval it gave, which marks the
/// intervals it names unsupported for a reader. Ends when `steps` closes or
/// `anchors` does.
#[allow(clippy::too_many_arguments)]
pub(super) async fn poll_anchors(
    mut fetch: impl FnMut(String) -> FetchFuture + Send,
    symbols: Vec<String>,
    policy: AnchorPolicy,
    wall_ns: impl Fn() -> i64 + Send,
    saved: SavedHold,
    counters: Arc<AnchorCounters>,
    mut steps: mpsc::UnboundedReceiver<StepSeen>,
    anchors: mpsc::UnboundedSender<Anchor>,
) {
    let now = Instant::now();
    let mut states: Vec<PollState> = symbols
        .into_iter()
        .zip(0u32..)
        .map(|(symbol, place)| PollState {
            symbol,
            due: now + policy.startup_spacing * place,
            last_start: None,
            last_counter: None,
            chase: None,
            non_hourly_warned: false,
        })
        .collect();
    let mut not_before = now + saved.remaining(wall_ns());
    // When the next request may start: `request_gap` after the last began.
    let mut next_request = now;
    let mut boundaries = Boundaries::new(wall_ns, &policy);
    loop {
        // Checked on every turn: a boundary can pass during a fetch.
        if let Some(boundary_ns) = boundaries.take_due() {
            let now = Instant::now();
            for state in &mut states {
                let until = Until::Reached(boundary_ns);
                if state.last_start.is_some_and(|start| until.done(start)) {
                    continue;
                }
                if state.chase.is_none() {
                    state.chase = Some(Chase { since: now, until });
                }
                state.due = state.due.min(now);
            }
        }
        let Some(next) = states.iter().map(|state| state.due).min() else {
            return;
        };
        let wake = next.max(not_before).max(next_request);
        tokio::select! {
            step = steps.recv() => {
                let Some(step) = step else { return };
                if let Some(state) = states.iter_mut().find(|state| state.symbol == step.symbol)
                    && state.chase.is_none()
                    && state.last_counter != Some(step.counter)
                {
                    let now = Instant::now();
                    state.chase = Some(Chase {
                        since: now,
                        until: Until::Moved(state.last_start),
                    });
                    state.due = now + policy.chase_every;
                }
                continue;
            }
            () = sleep_until(boundaries.fire_at) => continue,
            () = sleep_until(wake) => {}
        }
        let now = Instant::now();
        let Some(index) = (0..states.len())
            .filter(|&index| states[index].due <= now)
            .min_by_key(|&index| states[index].due)
        else {
            continue;
        };
        next_request = now + policy.request_gap;
        let fetched = fetch(states[index].symbol.clone()).await;
        let mut hold = None;
        if let Fetched::RateLimited(raw) = &fetched {
            let now_ns = (boundaries.wall_ns)();
            let asked = raw
                .as_deref()
                .and_then(|raw| rest_hold::parse_retry_after(raw, now_ns));
            let held = rest_hold::hold_for(asked, policy.default_backoff);
            saved.save(now_ns.saturating_add(i64::try_from(held.wait.as_nanos()).unwrap_or(0)));
            // Nothing is fetched while a 429 holds, so no chase's time runs
            // out during it.
            for chase in states.iter_mut().filter_map(|state| state.chase.as_mut()) {
                chase.since += held.wait;
            }
            hold = Some(held);
        }
        let state = &mut states[index];
        let mut failed = true;
        match fetched {
            Fetched::Anchor(anchor) => {
                failed = false;
                if anchor.funding_interval_seconds != Some(FUNDING_INTERVAL_SECONDS) {
                    counters.non_hourly.fetch_add(1, Ordering::Relaxed);
                    if !state.non_hourly_warned {
                        state.non_hourly_warned = true;
                        eprintln!(
                            "{VENUE} {}: WARNING: fundingIntervalSeconds is {:?}, not {FUNDING_INTERVAL_SECONDS}; anchors are still fetched on the hour, and the intervals this market's anchors name are unsupported",
                            state.symbol, anchor.funding_interval_seconds
                        );
                    }
                }
                let start = anchor.funding_start_interval;
                state.last_start = Some(start);
                state.last_counter = Some(anchor.counter);
                if let Some(chase) = &state.chase
                    && chase.until.done(start)
                {
                    state.chase = None;
                }
                if anchors.send(anchor).is_err() {
                    return;
                }
            }
            Fetched::RateLimited(raw) => {
                let total = counters.rate_limited.fetch_add(1, Ordering::Relaxed) + 1;
                let hold = hold.expect("a 429's hold");
                if super::worth_logging(total) || hold.capped_from.is_some() {
                    eprintln!(
                        "{VENUE} {}: market view answered 429 with Retry-After {}; {} ({total} so far)",
                        state.symbol,
                        raw.as_deref()
                            .map_or("missing".to_owned(), |raw| format!("{raw:?}")),
                        hold.describe()
                    );
                }
                not_before = Instant::now() + hold.wait;
            }
            Fetched::Failed(error) => {
                let total = counters.failures.fetch_add(1, Ordering::Relaxed) + 1;
                if super::worth_logging(total) {
                    eprintln!(
                        "{VENUE} {}: funding anchor failed ({total} so far): {error}",
                        state.symbol
                    );
                }
            }
        }
        let now = Instant::now();
        if let Some(chase) = &state.chase
            && now.duration_since(chase.since) >= policy.chase_limit
        {
            let total = counters.gave_up.fetch_add(1, Ordering::Relaxed) + 1;
            let what = match chase.until {
                Until::Moved(_) => "did not move after a step".to_owned(),
                Until::Reached(boundary_ns) => format!(
                    "did not reach the hour {}",
                    boundary_ns.div_euclid(1_000_000_000)
                ),
            };
            eprintln!(
                "{VENUE} {}: fundingStartIntervalTimestamp {what} within {}s; giving up ({total} so far)",
                state.symbol,
                policy.chase_limit.as_secs()
            );
            state.chase = None;
        }
        state.due = now
            + if state.chase.is_some() {
                policy.chase_every
            } else if failed {
                policy.retry_after_failure
            } else {
                policy.heartbeat
            };
    }
}
