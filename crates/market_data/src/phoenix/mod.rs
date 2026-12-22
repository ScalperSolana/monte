//! Phoenix Perpetuals (`PHOENIX`) websocket market data recorder.
//!
//! Connects to Phoenix's public websocket (`wss://perp-api.phoenix.trade/v1/ws`)
//! with one socket for every recorded market and subscribes each market's
//! `l2Book` (whole book images, `bypassExecutionBand` unset) and `trades`
//! (one taker order each, with exact lots and a per-market sequence number).
//! Each book image is archived as a whole-book `LevelPayload::Snapshot`, as
//! PENDLELOB's are, and each trade as an aggressor `LevelPayload::Trade`,
//! under `phoenix/events/<SYMBOL>USDCP/`, with the slot and slot index of
//! each event and the trade's lots beside them. Each socket read is
//! published per market on NATS through `LiveBatcher`, from the same
//! payloads.
//!
//! The same socket carries one `marketStatsV2` subscription for every
//! market, read for its funding counter and its mark. Each market's funding
//! rows go to a second Avro stream, `phoenix/funding/<SYMBOL>USDCP/`, with
//! the same segments, and a REST task fetches each market's interval start
//! beside it (see [`funding`]). Its mark and oracle price, with the mid
//! price and open interest beside them, go to a third,
//! `phoenix/mark/<SYMBOL>USDCP/`, a row each time the mark, its slot or the
//! oracle changes (see [`mark`]); an entry's mark is read apart from its
//! funding, so one never stops the other. Both side streams are archived
//! only, never published on NATS, and never stop the recorder or feed its
//! data-silence limit: a market whose funding or mark writer fails is
//! degraded in that stream alone and gets a new writer after a back-off
//! (see [`stream_writer`]).
//!
//! Markets are resolved at startup from Phoenix's REST market list
//! (`monte_venues::phoenix::fetch_definitions`), for crypto, equity and
//! commodity perpetuals. The recorder exits with an error, finalizing its open
//! segments, when the socket ends, sends an `error` frame or a channel it
//! did not subscribe, leaves a book or trades subscription unacked, goes
//! silent, or sends a trade whose sequence number does not follow the last
//! one on that connection. A market whose `marketStatsV2` subscription is
//! refused, left out of the ack or not acked in time has no funding recorded
//! and is asked for again on its own instead (see [`stats_coverage`]). A book image whose `(slot, slotIndex)` steps back is dropped
//! and counted; a crossed one, or one with a level that cannot be read or
//! is off the grid, is archived and published as an empty book for its
//! market alone, so consumers unseed until the next image. So is a book
//! gone stale: no accepted image for its limit, or a trade no image follows
//! (see [`book_freshness`]). A trade that cannot be read still stops the
//! recorder: trades are not resent, so one is never dropped silently.
//!
//! Thin markets send nothing while their book is still (ORCA went 47.5 s in
//! a 30-minute capture and 48.2 s in a 20-minute recording). Recorders send no heartbeat on
//! a market's subject, and the live runtime's silence limit is 30 s for
//! every off-chain feed, so a strategy on a thin Phoenix market sets its own
//! in its runtime JSON, about 120 s:
//! `feed_overrides.<instrument>.max_feed_silence_seconds` (see
//! `docs/architecture/feed-validity.md`).

mod book_freshness;
mod book_order;
pub(crate) mod config;
mod funding;
mod funding_writer;
mod mark;
mod parse;
mod record;
mod rest_hold;
mod stats_coverage;
mod stream_writer;
mod ws;

#[cfg(test)]
mod alignment_tests;
#[cfg(test)]
mod book_tests;
#[cfg(test)]
mod coverage_tests;
#[cfg(test)]
mod freshness_tests;
#[cfg(test)]
mod funding_tests;
#[cfg(test)]
mod mark_tests;
#[cfg(test)]
mod outage_tests;
#[cfg(test)]
mod tests;

use crate::avro_files::live_segment_start_for;
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns, rest_client};
use crate::recorder_websocket::{DEFAULT_SILENCE_LIMIT, drain_ready_frames};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema};
use book_freshness::{BookFreshness, BookLimits};
use book_order::BookOrder;
use config::{Config, MarketConfig};
use dotenvy::dotenv;
use funding::{AnchorCounters, AnchorPolicy, FundingTracker, RowKind, StatsEntry};
use funding_writer::{FundingSpec, FundingWriter};
use futures_util::StreamExt;
use mark::{MarkTracker, MarkWriter};
use monte_venues::phoenix::VENUE;
use parse::{WireFrame, parse_frame};
use record::{record_book, record_trades, record_unreadable_book, unseed_stale_book};
use stats_coverage::{Change, StatsCoverage};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use stream_writer::StreamSpec;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, interval, sleep_until};
use ws::Subscriptions;

/// How long a market may send no stats entry before the recorder warns:
/// stats come about once a second, so this is a stall of the market's
/// funding, which the book's data-silence limit does not see.
const STATS_SILENCE: Duration = Duration::from_secs(120);

/// How long one market may send no frame at all while the socket carries
/// others' before the recorder warns. The thinnest market recorded (ORCA)
/// has gone about 50 s without an image; the data-silence limit only sees
/// the whole socket go quiet, and a stale book is unseeded on its own
/// limits (see [`book_freshness`]). A warning only: the recorder goes on.
const MARKET_SILENCE: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 600 });

/// How long the `marketStatsV2` subscription may cover no market at all,
/// its retries on the socket failing too, before the recorder ends the run
/// so that its service restarts it and subscribes again on a new socket.
/// Funding is not recorded meanwhile, so it must not last until someone
/// restarts the recorder by hand; the restart costs the book a few seconds.
/// While some market is covered, the others are only retried and warned
/// about.
const FUNDING_RETRY: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 900 });

/// When a market last sent something, and whether the recorder has warned
/// that it went quiet. Each silence past the limit is warned about once,
/// counted, and its end noted.
struct SilenceWatch {
    last: Instant,
    warned: bool,
    silences: u64,
}

impl SilenceWatch {
    fn new(now: Instant) -> Self {
        Self {
            last: now,
            warned: false,
            silences: 0,
        }
    }

    /// Something arrived at `now`: how long the silence lasted, if it was
    /// one the recorder had warned about.
    fn heard(&mut self, now: Instant) -> Option<Duration> {
        let lasted = self
            .warned
            .then(|| now.saturating_duration_since(self.last));
        self.last = now;
        self.warned = false;
        lasted
    }

    /// Whether the market has, as of `now`, just been quiet for more than
    /// `limit`: true once per silence.
    fn went_silent(&mut self, now: Instant, limit: Duration) -> bool {
        if self.warned || now.saturating_duration_since(self.last) <= limit {
            return false;
        }
        self.warned = true;
        self.silences += 1;
        true
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phoenix_market_event.avsc"))
            .context("failed to parse PHOENIX Avro schema")?,
    ));
    let funding_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phoenix_funding.avsc"))
            .context("failed to parse PHOENIX funding Avro schema")?,
    ));
    let mark_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phoenix_mark.avsc"))
            .context("failed to parse PHOENIX mark Avro schema")?,
    ));
    App::from_config(config, schema, funding_schema, mark_schema)?
        .run()
        .await
}

struct MarketRuntime {
    config: MarketConfig,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    /// The newest book image's `(slot, slotIndex)`, and the images dropped
    /// for stepping back or taken without a known order.
    books: BookOrder,
    /// The newest trade's sequence number on this connection.
    last_trade: Option<u64>,
    /// Crossed images replaced with an empty book.
    crossed_books: u64,
    /// Images with a level that could not be read, off the grid, not
    /// positive or out of order, replaced with an empty book.
    bad_books: u64,
    /// The `phoenix/funding/` stream: rows held until the read is published.
    funding: FundingWriter,
    tracker: FundingTracker,
    /// The `phoenix/mark/` stream, beside funding and independent of it:
    /// rows held until the read is published.
    mark: MarkWriter,
    mark_tracker: MarkTracker,
    /// When this market's last stats entry came.
    stats_watch: SilenceWatch,
    /// When this market's last frame came, accepted or not.
    data_watch: SilenceWatch,
    /// When its last accepted image and valid trade came, and whether its
    /// book has gone stale (see [`book_freshness`]).
    freshness: BookFreshness,
    /// The receive time of its last archived row.
    last_received_ns: i64,
}

fn writer_spec(
    stream: &str,
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    let mut metadata = vec![
        ("exchange".to_owned(), VENUE.to_owned()),
        ("stream".to_owned(), stream.to_owned()),
        ("symbol".to_owned(), market.instrument_symbol.clone()),
        ("venue_symbol".to_owned(), market.venue_symbol.clone()),
        (
            "market_definition".to_owned(),
            market.definition_json.clone(),
        ),
    ];
    if stream == "events" {
        metadata.push(("execution_band".to_owned(), ws::EXECUTION_BAND.to_owned()));
    }
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join(stream),
        market_dir: market.market_dir.clone(),
        metadata,
        recording_start_ns,
        segment_duration,
        label: VENUE,
    }
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    let writer = RotatingAvroWriter::new(writer_spec(
        "events",
        schema,
        codec,
        data_dir,
        market,
        recording_start_ns,
        segment_duration,
    ));
    BackgroundAvroWriter::spawn(
        VENUE,
        format!("phoenix-avro-{}", market.instrument_symbol),
        writer,
    )
}

struct App {
    config: Config,
    markets: Vec<MarketRuntime>,
    /// When a book or trade last arrived.
    last_data: Instant,
    subscriptions: Option<Subscriptions>,
    recording_start_ns: i64,
    segment_duration_ns: Option<i64>,
    /// Markets whose counter just stepped, for the anchor task to chase.
    funding_steps: Option<mpsc::UnboundedSender<funding::StepSeen>>,
    /// Where the anchor task will send its anchors, until it starts.
    anchors_tx: Option<mpsc::UnboundedSender<funding::Anchor>>,
    anchor_task: Option<JoinHandle<()>>,
    anchor_counters: Arc<AnchorCounters>,
    /// `marketStatsV2` frames or entries that could not be read.
    bad_stats: u64,
    /// `marketStatsV2` entries whose mark could not be read.
    bad_marks: u64,
    /// Each market's `marketStatsV2` subscription, once sent.
    stats: Option<StatsCoverage>,
    /// Anchors not written because their market's stats were not
    /// subscribed.
    uncovered_anchors: u64,
}

impl App {
    fn from_config(
        config: Config,
        schema: &'static Schema,
        funding_schema: &'static Schema,
        mark_schema: &'static Schema,
    ) -> Result<Self> {
        let publisher = BestEffortNatsPublisher::from_env("phoenix-market-data-writer");
        let recording_start_ns = now_timestamp_ns()?;
        let publisher_session_id = new_publisher_session_id("phoenix");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok(MarketRuntime {
                    config: market.clone(),
                    live: LiveBatcher::new(
                        publisher.clone(),
                        LiveEnvelopeHeader::for_market(
                            VENUE,
                            &market.instrument_symbol,
                            Some("perp"),
                            &publisher_session_id,
                        ),
                    ),
                    writer: new_background(
                        schema,
                        config.avro_codec.codec(),
                        config.data_dir.clone(),
                        market,
                        recording_start_ns,
                        config.segment_duration,
                    )?,
                    books: BookOrder::default(),
                    last_trade: None,
                    crossed_books: 0,
                    bad_books: 0,
                    funding: FundingWriter::open(
                        FundingSpec {
                            schema: funding_schema,
                            codec: config.avro_codec.codec(),
                            data_dir: config.data_dir.clone(),
                            market: market.clone(),
                            segment_duration: config.segment_duration,
                        },
                        recording_start_ns,
                    )?,
                    tracker: FundingTracker::new(&market.venue_symbol, market.units),
                    mark: MarkWriter::open(
                        StreamSpec {
                            schema: mark_schema,
                            codec: config.avro_codec.codec(),
                            data_dir: config.data_dir.clone(),
                            market: market.clone(),
                            segment_duration: config.segment_duration,
                        },
                        recording_start_ns,
                    )?,
                    mark_tracker: MarkTracker::default(),
                    stats_watch: SilenceWatch::new(Instant::now()),
                    data_watch: SilenceWatch::new(Instant::now()),
                    freshness: BookFreshness::new(BookLimits {
                        max_age: config.book_max_age.of(&market.venue_symbol),
                        after_trade: config.book_after_trade.of(&market.venue_symbol),
                    }),
                    last_received_ns: 0,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let segment_duration_ns = config
            .segment_duration
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        Ok(Self {
            config,
            markets,
            last_data: Instant::now(),
            subscriptions: None,
            recording_start_ns,
            segment_duration_ns,
            funding_steps: None,
            anchors_tx: None,
            anchor_task: None,
            anchor_counters: Arc::new(AnchorCounters::default()),
            bad_stats: 0,
            bad_marks: 0,
            stats: None,
            uncovered_anchors: 0,
        })
    }

    /// Start the task that fetches each market's REST anchor once every
    /// book and trades subscription is acked and some market's stats are
    /// subscribed: until then, nothing on the socket needs an anchor, and
    /// its requests would compete with the handshake. It fetches every
    /// market; an uncovered market's anchors are not written.
    fn start_anchor_task_when_ready(&mut self) -> Result<()> {
        let ready = self
            .subscriptions
            .as_ref()
            .is_some_and(Subscriptions::book_and_trades_acked)
            && self.stats.as_ref().is_some_and(StatsCoverage::any_covered);
        if !ready {
            return Ok(());
        }
        let Some(anchors_tx) = self.anchors_tx.take() else {
            return Ok(());
        };
        let (steps_tx, steps_rx) = mpsc::unbounded_channel();
        let symbols = self
            .markets
            .iter()
            .map(|market| market.config.venue_symbol.clone())
            .collect();
        let policy = AnchorPolicy::default();
        self.anchor_task = Some(tokio::spawn(funding::poll_anchors(
            funding::http_fetch(
                rest_client(VENUE)?,
                self.config.api_url.clone(),
                policy.request_timeout,
            ),
            symbols,
            policy,
            || now_timestamp_ns().unwrap_or_default(),
            rest_hold::SavedHold::at(&self.config.data_dir),
            Arc::clone(&self.anchor_counters),
            steps_rx,
            anchors_tx,
        )));
        self.funding_steps = Some(steps_tx);
        Ok(())
    }

    fn segment_start(&self, timestamp_ns: i64) -> i64 {
        live_segment_start_for(
            timestamp_ns,
            self.recording_start_ns,
            self.segment_duration_ns,
        )
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        if let Some(task) = self.anchor_task.take() {
            task.abort();
        }
        self.funding_steps = None;
        for market in &mut self.markets {
            market.funding.begin_exit();
            market.mark.begin_exit();
        }
        let flush_result = self.flush_all();
        let close_result = self.close_writers();
        for market in &self.markets {
            if let Some(line) = record::freshness_report(market) {
                eprintln!("{line}");
            }
            if market.data_watch.silences > 0 {
                eprintln!(
                    "{VENUE} {}: went {} times without a frame for over {}s",
                    market.config.venue_symbol,
                    market.data_watch.silences,
                    MARKET_SILENCE.as_secs()
                );
            }
            let books = &market.books;
            if books.stale > 0
                || books.unindexed > 0
                || market.crossed_books > 0
                || market.bad_books > 0
            {
                eprintln!(
                    "{VENUE} {}: dropped {} book images that stepped back in (slot, slotIndex); {} came without a slotIndex, {} taken in the order they came within their slot; unseeded {} crossed ones and {} with a bad level",
                    market.config.venue_symbol,
                    books.stale,
                    books.unindexed,
                    books.unordered,
                    market.crossed_books,
                    market.bad_books
                );
            }
        }
        if let Some(stats) = &self.stats {
            for line in stats.report(Instant::now()) {
                eprintln!("{line}");
            }
        }
        for market in &self.markets {
            for line in [market.funding.report(), market.mark.report()]
                .into_iter()
                .flatten()
            {
                eprintln!("{line}");
            }
        }
        let counters = &self.anchor_counters;
        let stepped_back: u64 = self
            .markets
            .iter()
            .map(|market| market.tracker.stepped_back())
            .sum();
        let stalls: u64 = self
            .markets
            .iter()
            .map(|market| market.tracker.stalls())
            .sum();
        let duplicates: u64 = self
            .markets
            .iter()
            .map(|market| market.tracker.duplicates())
            .sum();
        let conflicts: u64 = self
            .markets
            .iter()
            .map(|market| market.tracker.conflicts())
            .sum();
        let silences: u64 = self
            .markets
            .iter()
            .map(|market| market.stats_watch.silences)
            .sum();
        let [unslotted, unindexed, unordered] = self
            .markets
            .iter()
            .map(|market| market.tracker.unkeyed())
            .fold([0; 3], |sum, each| {
                std::array::from_fn(|i| sum[i] + each[i])
            });
        eprintln!(
            "{VENUE} funding: {} unreadable marketStatsV2 frames or entries, {stepped_back} entries skipped for stepping back, {unslotted} without a slot and {unindexed} without a slotIndex ({unordered} taken in the order they came), {duplicates} exact duplicates ignored, {conflicts} conflicting counters skipped, {stalls} chains broken by a stall, {silences} stats silences over {}s, {} anchors of uncovered markets not written; anchor requests failed {}, rate limited {}, gave up chasing {}, non-hourly intervals {}",
            self.bad_stats,
            STATS_SILENCE.as_secs(),
            self.uncovered_anchors,
            counters.failures.load(Ordering::Relaxed),
            counters.rate_limited.load(Ordering::Relaxed),
            counters.gave_up.load(Ordering::Relaxed),
            counters.non_hourly.load(Ordering::Relaxed)
        );
        let [out_of_order, unmarked] = self
            .markets
            .iter()
            .map(|market| {
                [
                    market.mark_tracker.out_of_order,
                    market.mark_tracker.unmarked,
                ]
            })
            .fold([0; 2], |sum, each| [sum[0] + each[0], sum[1] + each[1]]);
        eprintln!(
            "{VENUE} mark: {} marketStatsV2 entries whose mark could not be read, {out_of_order} entries at or behind the newest (slot, slotIndex) skipped, {unmarked} without a markPrice",
            self.bad_marks
        );
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (anchors_tx, mut anchors) = mpsc::unbounded_channel();
        self.anchors_tx = Some(anchors_tx);
        let mut anchors_open = true;
        let (mut ws, receive_clock) = ws::connect(&self.config.ws_url).await?;
        let symbols: Vec<String> = self
            .markets
            .iter()
            .map(|market| market.config.venue_symbol.clone())
            .collect();
        self.subscriptions = Some(Subscriptions::subscribe(&mut ws, &symbols).await?);
        self.stats = Some(StatsCoverage::sent(&symbols, Instant::now()));
        self.last_data = Instant::now();

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.check_liveness(last_message)?;
                    self.unseed_stale_books()?;
                    if let Some(symbols) = self.check_stats()? {
                        eprintln!(
                            "{VENUE} funding: asking Phoenix again for marketStatsV2 of {}",
                            symbols.join(", ")
                        );
                        ws::subscribe_stats(&mut ws, &symbols).await?;
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                    self.check_stream_writers()?;
                }
                _ = shutdown.recv() => break,
                anchor = anchors.recv(), if anchors_open => match anchor {
                    Some(anchor) => self.record_anchor(anchor)?,
                    None => anchors_open = false,
                },
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        VENUE,
                        |text, received_ns| self.handle_text(text, received_ns),
                    )
                    .await?;
                    // Publish the read's envelopes, then queue its rows.
                    self.flush_all()?;
                    self.start_anchor_task_when_ready()?;
                }
            }
        }
        Ok(())
    }

    /// Any frame, a server ping included, keeps the socket alive for
    /// [`DEFAULT_SILENCE_LIMIT`]; Phoenix pings every 30 s. Pings alone do
    /// not keep it alive for longer than the data silence limit, and every
    /// book and trades subscription must be acked within the handshake
    /// timeout. One market gone quiet while others send, or a market's
    /// stats gone quiet, is warned about, never fatal.
    fn check_liveness(&mut self, last_message: Instant) -> Result<()> {
        if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
            bail!(
                "{VENUE} websocket silent for {}s",
                DEFAULT_SILENCE_LIMIT.as_secs()
            );
        }
        if self.last_data.elapsed() > self.config.data_silence {
            bail!(
                "{VENUE} websocket sent no book or trade for {}s",
                self.config.data_silence.as_secs()
            );
        }
        if let Some(subscriptions) = &self.subscriptions {
            subscriptions.check_deadline()?;
        }
        let now = Instant::now();
        for market in &mut self.markets {
            if market.data_watch.went_silent(now, MARKET_SILENCE)
                && worth_logging(market.data_watch.silences)
            {
                eprintln!(
                    "{VENUE} {}: WARNING: no frame in {}s while the socket carries other markets; still recording ({} such silences so far)",
                    market.config.venue_symbol,
                    MARKET_SILENCE.as_secs(),
                    market.data_watch.silences
                );
            }
        }
        if let Some(stats) = &self.stats {
            for market in &mut self.markets {
                if stats.is_covered(&market.config.venue_symbol)
                    && market.stats_watch.went_silent(now, STATS_SILENCE)
                    && worth_logging(market.stats_watch.silences)
                {
                    eprintln!(
                        "{VENUE} funding: WARNING: no marketStatsV2 entry for {} in {}s; its funding is not being recorded ({} such silences so far)",
                        market.config.venue_symbol,
                        STATS_SILENCE.as_secs(),
                        market.stats_watch.silences
                    );
                }
            }
        }
        Ok(())
    }

    /// Settle an overdue `marketStatsV2` request and repeat the warning for
    /// markets still uncovered; end the run when no market has been covered
    /// for [`FUNDING_RETRY`], so that a restart subscribes again. Returns
    /// the markets to ask for again now.
    fn check_stats(&mut self) -> Result<Option<Vec<String>>> {
        let now = Instant::now();
        let Some(stats) = &mut self.stats else {
            return Ok(None);
        };
        let (changes, retry) = stats.tick(now);
        let alert = stats.alert(now);
        let off_for = stats.none_covered_for(now);
        self.apply_stats_changes(changes, now);
        if let Some(alert) = alert {
            eprintln!("{alert}");
        }
        if off_for.is_some_and(|off_for| off_for > FUNDING_RETRY) {
            bail!(
                "{VENUE} funding has covered no market for {}s; ending the run so a restart subscribes again",
                FUNDING_RETRY.as_secs()
            );
        }
        Ok(retry)
    }

    /// Log what changed in the stats subscriptions, and start a newly
    /// covered market's chain again: its first frame is a new baseline.
    fn apply_stats_changes(&mut self, changes: Vec<Change>, now: Instant) {
        for change in changes {
            match change {
                Change::Covered { symbols, how } => {
                    for market in &mut self.markets {
                        if symbols.contains(&market.config.venue_symbol) {
                            market.tracker.break_chain();
                            market.stats_watch = SilenceWatch::new(now);
                        }
                    }
                    eprintln!(
                        "{VENUE} funding: marketStatsV2 covers {} ({how}); its funding is recorded from its next frame",
                        symbols.join(", ")
                    );
                }
                Change::Uncovered {
                    symbols,
                    state: _,
                    reason,
                    retry_in,
                } => eprintln!(
                    "{VENUE} funding: WARNING: funding of {} is not recorded, the book still is ({reason}); asking again in {}s",
                    symbols.join(", "),
                    retry_in.as_secs()
                ),
                Change::Noted(note) => eprintln!("{VENUE} funding: ignored {note}"),
            }
        }
    }

    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        // Only an accepted image or a valid trade keeps the socket's data
        // alive: not an image dropped for stepping back, nor an empty
        // `trades` array.
        let accepted = match parse_frame(text)? {
            WireFrame::Book(book) => {
                let market = self.market_heard(&book.coin)?;
                record_book(market, &book, received_ns)?
            }
            WireFrame::BadBook(book) => {
                let market = self.market_heard(&book.coin)?;
                record_unreadable_book(market, &book, received_ns)?
            }
            WireFrame::Trades(trades) => {
                let market = self.market_heard(&trades.symbol)?;
                record_trades(market, &trades, received_ns)?
            }
            // Funding and mark only: no data-silence reset, no live envelope.
            WireFrame::Stats(text) => {
                self.record_stats(text, received_ns);
                false
            }
            WireFrame::StatsError(text) => {
                let now = Instant::now();
                let stats = self
                    .stats
                    .as_mut()
                    .context("marketStatsV2 error before any subscribe")?;
                let changes = stats.on_error(text, now);
                self.apply_stats_changes(changes, now);
                false
            }
            WireFrame::Ack(ack) if &*ack.subscription.channel == "marketStatsV2" => {
                let now = Instant::now();
                let stats = self
                    .stats
                    .as_mut()
                    .context("subscriptionStatus before any subscribe")?;
                let changes = stats.on_ack(&ack, now);
                self.apply_stats_changes(changes, now);
                false
            }
            WireFrame::Ack(ack) => {
                self.subscriptions
                    .as_mut()
                    .context("subscriptionStatus before any subscribe")?
                    .acknowledge(&ack)?;
                false
            }
        };
        if accepted {
            self.last_data = Instant::now();
        }
        Ok(())
    }

    /// Publish an empty book for every market whose book has gone stale
    /// (see [`book_freshness`]): never fatal, and no other market is
    /// touched.
    fn unseed_stale_books(&mut self) -> Result<()> {
        let now = Instant::now();
        let now_ns = now_timestamp_ns()?;
        let mut unseeded = false;
        for market in &mut self.markets {
            if let Some(expiry) = market.freshness.due(now) {
                unseed_stale_book(market, expiry, now_ns);
                unseeded = true;
            }
        }
        if unseeded {
            self.flush_all()?;
        }
        Ok(())
    }

    /// The market a frame names, noted as heard from: the frame need not
    /// be accepted.
    fn market_heard(&mut self, venue_symbol: &str) -> Result<&mut MarketRuntime> {
        let now = Instant::now();
        let market = self.market_mut(venue_symbol)?;
        if let Some(lasted) = market.data_watch.heard(now) {
            eprintln!(
                "{VENUE} {}: frames resumed after {}s",
                market.config.venue_symbol,
                lasted.as_secs()
            );
        }
        Ok(market)
    }

    fn market_mut(&mut self, venue_symbol: &str) -> Result<&mut MarketRuntime> {
        self.markets
            .iter_mut()
            .find(|market| market.config.venue_symbol == venue_symbol)
            .with_context(|| {
                format!("{VENUE} sent data for {venue_symbol:?}, which is not recorded")
            })
    }

    /// Write one `marketStatsV2` frame's funding and mark rows. A frame
    /// that cannot be read, or a market's entry that cannot, is counted and
    /// logged, and the market's next frame writes no step. Each entry's mark
    /// is read before its funding and apart from it: an entry without a
    /// funding counter, or whose funding cannot be read, still writes its
    /// mark, and a mark that cannot be read leaves the funding alone.
    fn record_stats(&mut self, text: &str, received_ns: i64) {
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
        for wire in &stats.stats {
            // An entry covers a market its subscription had not.
            let now = Instant::now();
            if let Some(change) = self
                .stats
                .as_mut()
                .and_then(|coverage| coverage.on_entry(&wire.symbol, now))
            {
                self.apply_stats_changes(vec![change], now);
            }
            let Some(market) = self
                .markets
                .iter_mut()
                .find(|market| market.config.venue_symbol == *wire.symbol)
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
            if let Some(lasted) = market.stats_watch.heard(Instant::now()) {
                eprintln!(
                    "{VENUE} funding: marketStatsV2 entries for {} resumed after {}s",
                    market.config.venue_symbol,
                    lasted.as_secs()
                );
            }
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
    fn record_anchor(&mut self, anchor: funding::Anchor) -> Result<()> {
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

    /// Publish every market's envelope and queue its rows, every market
    /// even after one fails; the first failure is returned.
    fn flush_all(&mut self) -> Result<()> {
        on_every(&mut self.markets, |market| {
            market.live.flush();
            let released = market.writer.release();
            market.funding.release();
            market.mark.release();
            released
        })
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in &mut self.markets {
            market.writer.close_expired(now_ns)?;
            market.funding.close_expired(now_ns);
            market.mark.close_expired(now_ns);
        }
        Ok(())
    }

    /// Reopen failed funding and mark writers whose back-off has passed,
    /// and repeat the warning for markets still degraded. A new funding
    /// writer breaks the market's chain, so its first row starts a new one;
    /// a new mark writer forgets the last row, so the next entry writes one.
    fn check_stream_writers(&mut self) -> Result<()> {
        let now = Instant::now();
        let wall_ns = now_timestamp_ns()?;
        for market in &mut self.markets {
            let funding = market.funding.check(now, wall_ns);
            if funding.reopened {
                market.tracker.break_chain();
            }
            let mark = market.mark.check(now, wall_ns);
            if mark.reopened {
                market.mark_tracker.forget();
            }
            for line in funding.log.into_iter().chain(mark.log) {
                eprintln!("{line}");
            }
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        on_every(&mut self.markets, |market| {
            let closed = market.writer.close();
            market.funding.close();
            market.mark.close();
            closed
        })
    }
}

/// Run `step` on every item, going on after one fails, and return the
/// first failure: one market's writer must not keep the others' rows from
/// their files.
fn on_every<T>(items: &mut [T], mut step: impl FnMut(&mut T) -> Result<()>) -> Result<()> {
    let mut first_error = None;
    for item in items {
        if let Err(err) = step(item) {
            first_error.get_or_insert(err);
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Stats frames come about once a second and book images several times a
/// second, so a fault that repeats is logged for its first ten occurrences
/// and then every thousandth.
fn worth_logging(count: u64) -> bool {
    count <= 10 || count.is_multiple_of(1_000)
}
