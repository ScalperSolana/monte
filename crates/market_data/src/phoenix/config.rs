//! Configuration and startup market resolution for `phoenix_recorder`.

use super::book_freshness::{DEFAULT_AFTER_TRADE, DEFAULT_MAX_AGE, PerMarket};
use super::events_writer::DEFAULT_EVENTS_FLUSH;
use super::parse::MarketUnits;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, now_timestamp_ns, parse_env,
    parse_segment_duration_env, rest_client, run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::phoenix::{self, DEFAULT_API_URL, DEFAULT_WS_URL, MarketDefinition, VENUE};
use serde::Deserialize;
use std::path::PathBuf;
use tokio::time::Duration;

/// The venue's directory under `MARKET_DATA_ROOT`.
pub(super) const ROOT_DIR: &str = "phoenix";

/// The asset classes the recorder records. Equity and commodity markets were
/// captured live through US hours, the US close and after hours on 21 December
/// (books, trades and stats on the same shapes as crypto). Their images are
/// those the after-hours execution band filters, as for every market here
/// (`execution_band` = `filtered`). FX markets carry no asset class and stay
/// refused.
pub(super) const RECORDED_ASSET_CLASSES: [&str; 3] = ["crypto", "equities", "commodities"];

/// How long the socket may carry no book or trade before the recorder stops,
/// while server pings still arrive. Every subscribed market is on the one
/// socket, so this is the quiet spell of the busiest of them: a few seconds
/// for SOL, BTC or ETH, and up to 47.5 s seen on ORCA alone in a 30-minute capture.
pub(super) const DEFAULT_DATA_SILENCE: Duration =
    Duration::from_secs(if cfg!(test) { 3 } else { 120 });

/// How long a market whose `marketStatsV2` is subscribed may send no stats
/// entry before it counts as silent and is asked for again on its own.
/// About 100 times the normal gap: in two minutes of one subscription for
/// 30 markets beside ORCA's own one-market subscription (20 Dec 2026),
/// every frame carried an entry for each of its markets, about one a
/// second, and no market's entries were more than 1.23 s apart on either
/// stream, thin markets included.
pub(super) const DEFAULT_STATS_SILENCE: Duration = Duration::from_secs(120);

/// One entry in `MARKET_DATA_RECORDED_INSTRUMENTS`: the market's symbol as
/// Phoenix spells it, `{"symbol": "SOL"}` or `{"symbol": "kBONK"}`.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedMarket {
    pub symbol: String,
}

#[derive(Clone, Debug)]
pub(super) struct MarketConfig {
    /// `SOL`, `kBONK`: what the websocket subscribes with and names.
    pub(super) venue_symbol: String,
    /// `SOLUSDCP`.
    pub(super) instrument_symbol: String,
    pub(super) market_dir: String,
    pub(super) units: MarketUnits,
    /// The market's definition, as each segment's `market_definition`
    /// header holds it.
    pub(super) definition_json: String,
}

impl MarketConfig {
    pub(super) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        Ok(Self {
            venue_symbol: definition.venue_symbol.clone(),
            instrument_symbol: definition.symbol().to_owned(),
            market_dir: definition.market_dir(),
            units: MarketUnits::of(definition),
            definition_json: serde_json::to_string(definition)
                .context("failed to encode a PHOENIX market definition")?,
        })
    }
}

#[derive(Clone, Debug)]
pub(super) struct Config {
    pub(super) data_dir: PathBuf,
    pub(super) ws_url: String,
    /// `PHOENIX_API_URL`: the REST origin the funding anchor is fetched from.
    pub(super) api_url: String,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    /// `PHOENIX_DATA_SILENCE_SECONDS`.
    pub(super) data_silence: Duration,
    /// `PHOENIX_STATS_SILENCE_SECONDS`, or [`DEFAULT_STATS_SILENCE`].
    pub(super) stats_silence: Duration,
    /// `PHOENIX_BOOK_MAX_AGE_SECONDS`: how long a market's book may go
    /// without an accepted image before it is unseeded.
    pub(super) book_max_age: PerMarket,
    /// `PHOENIX_BOOK_AFTER_TRADE_SECONDS`: how long a trade may go without
    /// an accepted image after it before the book is unseeded.
    pub(super) book_after_trade: PerMarket,
    /// `PHOENIX_EVENTS_FLUSH_SECONDS`: how often a market's events rows
    /// are flushed to its file while rows come; None (`0`) waits for a
    /// full block.
    pub(super) events_flush: Option<Duration>,
    /// `PHOENIX_ANCHOR_REQUEST_GAP_MS`: the funding anchor poller's gap
    /// between requests, or None for its default.
    pub(super) anchor_request_gap: Option<Duration>,
    pub(super) markets: Vec<MarketConfig>,
}

/// Refuse every market whose asset class is not one of
/// [`RECORDED_ASSET_CLASSES`], or that has none (Phoenix gives FX markets no
/// asset class).
pub(super) fn refuse_unrecorded_asset_classes(definitions: &[MarketDefinition]) -> Result<()> {
    let refused: Vec<String> = definitions
        .iter()
        .filter(|definition| {
            !definition
                .asset_class
                .as_deref()
                .is_some_and(|class| RECORDED_ASSET_CLASSES.contains(&class))
        })
        .map(|definition| {
            format!(
                "{} ({})",
                definition.venue_symbol,
                definition
                    .asset_class
                    .as_deref()
                    .unwrap_or("no asset class")
            )
        })
        .collect();
    if !refused.is_empty() {
        bail!(
            "{VENUE} records only {} markets; refusing {}",
            RECORDED_ASSET_CLASSES.join(", "),
            refused.join(", ")
        );
    }
    Ok(())
}

/// `PHOENIX_DATA_SILENCE_SECONDS`, or [`DEFAULT_DATA_SILENCE`].
fn data_silence_env() -> Result<Duration> {
    silence_env("PHOENIX_DATA_SILENCE_SECONDS", DEFAULT_DATA_SILENCE)
}

/// Whole seconds, at least one, from `name`, or `default`.
fn silence_env(name: &str, default: Duration) -> Result<Duration> {
    match parse_env::<u64>(name)? {
        Some(0) => bail!("{name} must be at least 1"),
        Some(seconds) => Ok(Duration::from_secs(seconds)),
        None => Ok(default),
    }
}

/// `PHOENIX_EVENTS_FLUSH_SECONDS`, or [`DEFAULT_EVENTS_FLUSH`]; `0` turns
/// the timed flush off.
pub(super) fn events_flush_env() -> Result<Option<Duration>> {
    Ok(match parse_env::<u64>("PHOENIX_EVENTS_FLUSH_SECONDS")? {
        Some(0) => None,
        Some(seconds) => Some(Duration::from_secs(seconds)),
        None => Some(DEFAULT_EVENTS_FLUSH),
    })
}

/// The most `PHOENIX_ANCHOR_REQUEST_GAP_MS` takes: 60 markets' boundary
/// fetches still end 10 minutes into the hour that names them, inside a
/// chase's limit.
pub(super) const MAX_ANCHOR_REQUEST_GAP_MS: u64 = 10_000;

/// `PHOENIX_ANCHOR_REQUEST_GAP_MS`, whole milliseconds up to
/// [`MAX_ANCHOR_REQUEST_GAP_MS`] (`0` sends each anchor request as soon as
/// the last returns), or None for the poller's default.
pub(super) fn anchor_request_gap_env() -> Result<Option<Duration>> {
    const NAME: &str = "PHOENIX_ANCHOR_REQUEST_GAP_MS";
    match parse_env::<u64>(NAME)? {
        Some(millis) if millis > MAX_ANCHOR_REQUEST_GAP_MS => {
            bail!("{NAME} must be at most {MAX_ANCHOR_REQUEST_GAP_MS}")
        }
        millis => Ok(millis.map(Duration::from_millis)),
    }
}

/// A per-market book limit from `name`, refusing a market not requested.
fn book_limit_env(name: &str, default: Duration, symbols: &[String]) -> Result<PerMarket> {
    let raw = env_var_any(&[name]);
    let limits = PerMarket::parse(name, raw.as_deref(), default)?;
    let unknown = limits.unknown(symbols);
    if !unknown.is_empty() {
        bail!("{name} names {}, which is not recorded", unknown.join(", "));
    }
    Ok(limits)
}

impl Config {
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(ROOT_DIR);
        let ws_url = env_var_any(&["PHOENIX_WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_owned());
        let api_url =
            env_var_any(&["PHOENIX_API_URL"]).unwrap_or_else(|| DEFAULT_API_URL.to_owned());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let data_silence = data_silence_env()?;
        let stats_silence = silence_env("PHOENIX_STATS_SILENCE_SECONDS", DEFAULT_STATS_SILENCE)?;
        let events_flush = events_flush_env()?;
        let anchor_request_gap = anchor_request_gap_env()?;

        let symbols: Vec<String> = load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.symbol)
            .collect();
        ensure!(
            !symbols.is_empty(),
            "{VENUE} recorded instruments must list at least one market"
        );
        let book_max_age =
            book_limit_env("PHOENIX_BOOK_MAX_AGE_SECONDS", DEFAULT_MAX_AGE, &symbols)?;
        let book_after_trade = book_limit_env(
            "PHOENIX_BOOK_AFTER_TRADE_SECONDS",
            DEFAULT_AFTER_TRADE,
            &symbols,
        )?;
        let http = rest_client(VENUE)?;
        // A 429 is waited out here, and the wait saved, rather than ending
        // the run: a supervised restart would ask again within seconds.
        let resolved = super::rest_hold::fetch_markets(
            || phoenix::fetch_definitions(&http, &api_url, &symbols),
            &super::rest_hold::SavedHold::at(&data_dir),
            || now_timestamp_ns().unwrap_or_default(),
        )
        .await
        .map_err(|err| anyhow!(err))?;
        // A market the venue has paused or delisted must not stop the
        // others: it is left out, loudly, until a restart finds it trading.
        for reason in &resolved.skipped {
            eprintln!(
                "{VENUE}: WARNING: not recording a requested market: {reason}. Restart the recorder to pick it up once it trades again"
            );
        }
        refuse_unrecorded_asset_classes(&resolved.definitions)?;
        let markets = resolved
            .definitions
            .iter()
            .map(MarketConfig::from_definition)
            .collect::<Result<Vec<_>>>()?;
        for market in &markets {
            eprintln!(
                "{VENUE}: recording {} as PHOENIX.{}: {}",
                market.venue_symbol, market.instrument_symbol, market.definition_json
            );
        }

        Ok(Self {
            data_dir,
            ws_url,
            api_url,
            run_seconds,
            segment_duration,
            avro_codec,
            data_silence,
            stats_silence,
            book_max_age,
            book_after_trade,
            events_flush,
            anchor_request_gap,
            markets,
        })
    }
}
