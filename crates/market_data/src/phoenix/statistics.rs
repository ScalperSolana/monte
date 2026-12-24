//! Market statistics run independently of Phoenix event capture. Every
//! market has its own funding chain, mark ordering and writer recovery.
use super::config::{Config, MarketConfig};
use super::events_writer::FeedStop;
use super::funding::{self, AnchorCounters, AnchorPolicy, FundingTracker};
use super::funding_writer::FundingWriter;
use super::mark::{MarkTracker, MarkWriter};
use super::parse::WireAck;
use super::stats_coverage::{Change, StatsCoverage};
use super::stats_values::StatsReadCounts;
use super::stream_health::{HEALTH_EVERY, MarketHealth, Warnings};
use super::stream_writer::StreamSpec;
use super::{rest_hold, ws};
use crate::avro_files::live_segment_start_for;
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns, rest_client};
use crate::recorder_websocket::{drain_ready_frames, skip_interval};
use crate::rotating_writer::RotatingWriterSpec;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Schema};
use futures_util::{SinkExt, StreamExt};
use monte_venues::phoenix::VENUE;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;

const FUNDING_RETRY: Duration = Duration::from_secs(900);

/// Entry point for the optional Phoenix statistics recorder binary.
pub async fn run_stats_from_env() -> Result<()> {
    dotenvy::dotenv().ok();
    let mut app = App::new(Config::from_env().await?)?;
    let result = app.run_loop().await;
    let closed = app.finish();
    result.and(closed)
}

struct MarketRuntime {
    config: MarketConfig,
    health: MarketHealth,
    funding: FundingWriter,
    tracker: FundingTracker,
    mark: MarkWriter,
    mark_tracker: MarkTracker,
}

pub(super) fn writer_spec(
    stream: &str,
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    let metadata = vec![
        ("exchange".to_owned(), VENUE.to_owned()),
        ("stream".to_owned(), stream.to_owned()),
        ("symbol".to_owned(), market.instrument_symbol.clone()),
        ("venue_symbol".to_owned(), market.venue_symbol.clone()),
        (
            "market_definition".to_owned(),
            market.definition_json.clone(),
        ),
    ];
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join(stream),
        market_dir: market.instrument_symbol.clone(),
        metadata,
        recording_start_ns,
        segment_duration,
        label: VENUE,
    }
}

pub(super) struct App {
    config: Config,
    markets: Vec<MarketRuntime>,
    last_data: Instant,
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
    /// Unreadable `marketStatsV2` frames and entries, and malformed values.
    stats_reads: StatsReadCounts,
    /// Each market's `marketStatsV2` subscription, once sent.
    stats: Option<StatsCoverage>,
    /// Anchors not written because their market's stats were not
    /// subscribed.
    uncovered_anchors: u64,
    /// Where every writer's last segment of the run ends.
    feed_stop: FeedStop,
    /// Rate-limited warnings of rejected stats values.
    warnings: Warnings,
    /// When the last health line was logged.
    health_logged: Instant,
}

impl App {
    fn new(config: Config) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let feed_stop = FeedStop::default();
        let now = Instant::now();
        let funding_schema = super::funding_schema()?;
        let mark_schema = super::mark_schema()?;
        let markets = config
            .markets
            .iter()
            .map(|market| {
                let spec = |schema| StreamSpec {
                    schema,
                    codec: config.avro_codec.codec(),
                    data_dir: config.data_dir.clone(),
                    market: market.clone(),
                    segment_duration: config.segment_duration,
                    stop: feed_stop.clone(),
                    timed_flush: Some(Duration::from_secs(15)),
                };
                Ok(MarketRuntime {
                    config: market.clone(),
                    health: MarketHealth::new(now),
                    funding: FundingWriter::open(spec(funding_schema), recording_start_ns)?,
                    tracker: FundingTracker::new(&market.venue_symbol, market.units),
                    mark: MarkWriter::open(spec(mark_schema), recording_start_ns)?,
                    mark_tracker: MarkTracker::default(),
                })
            })
            .collect::<Result<_>>()?;
        let segment_duration_ns = config
            .segment_duration
            .map(|d| d.as_nanos().min(i64::MAX as u128) as i64);
        Ok(Self {
            config,
            markets,
            last_data: now,
            recording_start_ns,
            segment_duration_ns,
            funding_steps: None,
            anchors_tx: None,
            anchor_task: None,
            anchor_counters: Arc::default(),
            bad_stats: 0,
            bad_marks: 0,
            stats_reads: StatsReadCounts::default(),
            stats: None,
            uncovered_anchors: 0,
            feed_stop,
            warnings: Warnings::default(),
            health_logged: now,
        })
    }

    // Do not start REST polling until at least one subscription is covered.
    fn start_anchor_task_when_ready(&mut self) -> Result<()> {
        let ready = self.stats.as_ref().is_some_and(StatsCoverage::any_covered);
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
        let mut policy = AnchorPolicy::default();
        if let Some(gap) = self.config.anchor_request_gap {
            policy.request_gap = gap;
        }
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

    fn finish(&mut self) -> Result<()> {
        let stopped = now_timestamp_ns();
        if let Ok(ns) = &stopped {
            self.feed_stop.set(*ns);
        }
        if let Some(task) = self.anchor_task.take() {
            task.abort();
        }
        self.funding_steps = None;
        let mut failed = false;
        for market in &mut self.markets {
            market.funding.begin_exit();
            market.mark.begin_exit();
            market.funding.release();
            market.mark.release();
        }
        for market in &mut self.markets {
            for line in [
                market.funding.close(),
                market.mark.close(),
                market.funding.report(),
                market.mark.report(),
            ]
            .into_iter()
            .flatten()
            {
                eprintln!("{line}");
            }
            failed |= market.funding.degraded() || market.mark.degraded();
        }
        if let Some(stats) = &self.stats {
            for line in stats.report(Instant::now()) {
                eprintln!("{line}");
            }
            eprintln!("{VENUE} stats silence events: {}", stats.silences());
        }
        eprintln!(
            "{VENUE} stats: {} invalid funding entries or frames, {} rejected marks, {} skipped anchors, {}",
            self.bad_stats,
            self.bad_marks,
            self.uncovered_anchors,
            self.stats_reads.report()
        );
        stopped?;
        ensure!(!failed, "Phoenix statistics writer degraded at shutdown");
        Ok(())
    }

    fn check_health(&mut self, now: Instant, wall_ns: i64) {
        let log = now.duration_since(self.health_logged) >= HEALTH_EVERY;
        if log {
            self.health_logged = now;
        }
        for line in self.warnings.summaries(now) {
            eprintln!("{line}");
        }
        for market in &mut self.markets {
            let symbol = &market.config.venue_symbol;
            for line in market
                .health
                .check(symbol, now, self.config.stats_silence)
                .into_iter()
                .chain(market.funding.health.check(symbol, now))
                .chain(market.mark.health.check(symbol, now))
            {
                eprintln!("{line}");
            }
            if log {
                eprintln!(
                    "{VENUE} {symbol} {} {} {}",
                    market.health.describe(now),
                    market.funding.health.describe(wall_ns),
                    market.mark.health.describe(wall_ns)
                );
            }
        }
    }

    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Header<'a> {
            #[serde(borrow)]
            channel: crate::recorder_common::WsStr<'a>,
        }
        let now = Instant::now();
        // Let the statistics parser break the funding chain on an unreadable
        // data frame. A header decode would reject the entire JSON first.
        if text.starts_with(r#"{"channel":"marketStatsV2","#) {
            self.record_stats(text, received_ns);
            return Ok(());
        }
        let frame: Header<'_> =
            serde_json::from_str(text).context("invalid Phoenix statistics header")?;
        let changes = match &*frame.channel {
            "marketStatsV2" => {
                self.record_stats(text, received_ns);
                return Ok(());
            }
            "subscriptionStatus" => {
                let ack: WireAck<'_> = serde_json::from_str(text)?;
                ensure!(
                    &*ack.subscription.channel == "marketStatsV2",
                    "unexpected Phoenix subscription"
                );
                self.stats
                    .as_mut()
                    .context("status before subscription")?
                    .on_ack(&ack, now)
            }
            "error" => self
                .stats
                .as_mut()
                .context("error before subscription")?
                .on_error(text, now),
            other => bail!("unexpected Phoenix statistics channel {other}"),
        };
        self.apply_stats_changes(changes);
        Ok(())
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (anchors_tx, mut anchors) = mpsc::unbounded_channel();
        self.anchors_tx = Some(anchors_tx);

        let (mut ws, receive_clock) = ws::connect(&self.config.ws_url).await?;
        let symbols: Vec<String> = self
            .markets
            .iter()
            .map(|market| market.config.venue_symbol.clone())
            .collect();

        ws::subscribe_stats(&mut ws, &symbols).await?;
        self.last_data = Instant::now();
        self.stats = Some(
            StatsCoverage::sent(&symbols, self.last_data).silent_after(self.config.stats_silence),
        );
        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = skip_interval(Duration::from_secs(1));
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        loop {
            tokio::select! {
                _ = heartbeat.tick() => {
                    timeout(ws::HANDSHAKE_TIMEOUT,ws.send(Message::Ping(Vec::new().into()))).await
                        .context("Phoenix stats ping timed out")??;
                }
                _ = rotate_tick.tick() => {
                    ensure!(self.last_data.elapsed() <= self.config.stats_silence,
                        "Phoenix statistics socket has no valid funding or mark data");
                    if let Some((unsubscribe, symbols)) = self.check_stats()? {
                        for old in unsubscribe {ws::unsubscribe_stats(&mut ws, &old).await?;}
                        ws::subscribe_stats(&mut ws, &symbols).await?;
                    }
                    let now_ns=now_timestamp_ns()?;
                    for market in &mut self.markets {
                        market.funding.close_expired(now_ns);
                        market.mark.close_expired(now_ns);
                    }
                    self.check_stream_writers()?;
                    self.check_health(Instant::now(),now_ns);
                }
                _ = shutdown.recv() => break,
                anchor = anchors.recv() => match anchor {
                    Some(anchor) => self.record_anchor(anchor)?,
                    None => bail!("Phoenix anchor poller stopped unexpectedly"),
                },
                _ = async {
                    if let Some(stop) = stop_at { sleep_until(stop).await; }
                    else { std::future::pending::<()>().await; }
                } => break,
                message = ws.next() => {
                    let result = drain_ready_frames(&mut ws,&receive_clock,message,VENUE,
                        |text, received_ns| self.handle_text(text,received_ns)).await;
                    for market in &mut self.markets {
                        market.funding.release();
                        market.mark.release();
                    }
                    result?;
                    self.start_anchor_task_when_ready()?;
                }
            }
        }
        Ok(())
    }

    /// Settle an overdue `marketStatsV2` request and repeat the warning for
    /// markets still uncovered; end the run when no market has been covered
    /// for [`FUNDING_RETRY`], so that a restart subscribes again. Returns
    /// the streams to unsubscribe first, and the markets to ask for again
    /// now.
    #[allow(clippy::type_complexity)]
    fn check_stats(&mut self) -> Result<Option<(Vec<Vec<String>>, Vec<String>)>> {
        let now = Instant::now();
        let Some(stats) = &mut self.stats else {
            return Ok(None);
        };
        let (changes, retry) = stats.tick(now);
        let retry = retry.map(|symbols| (stats.take_unsubscribes(), symbols));
        let alert = stats.alert(now);
        let off_for = stats.none_covered_for(now);
        self.apply_stats_changes(changes);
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
    fn apply_stats_changes(&mut self, changes: Vec<Change>) {
        for change in changes {
            match change {
                Change::Covered { symbols, how } => {
                    for market in &mut self.markets {
                        if symbols.contains(&market.config.venue_symbol) {
                            if market.tracker.has_chain() {
                                market.health.gap("stats covered again");
                            }
                            market.tracker.break_chain();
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
                    "{VENUE} funding: WARNING: funding of {} is not recorded ({reason}); asking again in {}s",
                    symbols.join(", "),
                    retry_in.as_secs()
                ),
                Change::Acked { symbols, how } => eprintln!(
                    "{VENUE} funding: marketStatsV2 {how} for {}; not covered until its first entry arrives, its funding still not recorded",
                    symbols.join(", ")
                ),
                Change::Noted(note) => eprintln!("{VENUE} funding: ignored {note}"),
            }
        }
    }
    fn check_stream_writers(&mut self) -> Result<()> {
        let now = Instant::now();
        let wall_ns = now_timestamp_ns()?;
        for market in &mut self.markets {
            let funding = market.funding.check(now, wall_ns);
            if funding.reopened {
                if market.tracker.has_chain() {
                    market.health.gap("a new funding writer");
                }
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
}

pub(super) fn worth_logging(count: u64) -> bool {
    count <= 10 || count.is_multiple_of(1_000)
}

#[path = "stats_record.rs"]
mod stats_record;
