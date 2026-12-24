//! Resolve against the same listings as the event recorder. A restart of the
//! statistics process must also respect a saved REST rate limit.
use super::QUOTE_LOT_DECIMALS;
use super::parse::MarketUnits;
use super::rest_hold::{self, FetchError, SavedHold};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, now_timestamp_ns, parse_env,
    parse_segment_duration_env, rest_client, run_seconds_env,
};
use anyhow::{Result, anyhow, ensure};
use monte_venues::phoenix::{self, ExchangeView, VENUE};
use std::path::PathBuf;
use std::time::Duration;

pub(super) const DEFAULT_STATS_SILENCE: Duration = Duration::from_secs(120);

#[derive(Clone, Debug)]
pub(super) struct MarketConfig {
    pub(super) venue_symbol: String,
    pub(super) instrument_symbol: String,
    pub(super) definition_json: String,
    pub(super) units: MarketUnits,
}

pub(super) struct Config {
    pub(super) data_dir: PathBuf,
    pub(super) api_url: String,
    pub(super) ws_url: String,
    pub(super) markets: Vec<MarketConfig>,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) stats_silence: Duration,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) anchor_request_gap: Option<Duration>,
}

async fn exchange(http: &reqwest::Client, url: &str) -> Result<ExchangeView, FetchError> {
    let failed = |e: reqwest::Error| FetchError::Failed(e.without_url().to_string());
    let response = http.get(url).send().await.map_err(failed)?;
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(FetchError::RateLimited {
            retry_after: response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|h| h.to_str().ok())
                .map(str::to_owned),
            message: "Phoenix exchange view rate limited".into(),
        });
    }
    response
        .error_for_status()
        .map_err(failed)?
        .json()
        .await
        .map_err(failed)
}

impl Config {
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(phoenix::ARCHIVE_DIR);
        let api_url = env_var_any(&["PHOENIX_REST_URL", "PHOENIX_API_URL"])
            .unwrap_or_else(|| phoenix::DEFAULT_REST_URL.to_owned());
        let ws_url =
            env_var_any(&["PHOENIX_WS_URL"]).unwrap_or_else(|| phoenix::DEFAULT_WS_URL.to_owned());
        let requests: Vec<phoenix::MarketRequest> = load_recorded()?;
        ensure!(
            !requests.is_empty(),
            "at least one Phoenix market is required"
        );
        let silence = parse_env::<u64>("PHOENIX_STATS_SILENCE_SECONDS")?
            .unwrap_or(DEFAULT_STATS_SILENCE.as_secs());
        ensure!(
            (1..=3600).contains(&silence),
            "PHOENIX_STATS_SILENCE_SECONDS must be 1..=3600"
        );
        let gap = parse_env::<u64>("PHOENIX_ANCHOR_REQUEST_GAP_MS")?;
        ensure!(
            gap.is_none_or(|n| n <= 10_000),
            "PHOENIX_ANCHOR_REQUEST_GAP_MS must be at most 10000"
        );
        // Lock before reading or updating the saved hold. The events recorder
        // may run alongside us, but another statistics writer cannot.
        crate::archive_lock::claim_category(&data_dir, "funding")?;
        crate::archive_lock::claim_category(&data_dir, "mark")?;
        let client = rest_client(VENUE)?;
        let url = format!("{}/v1/view/exchange", api_url.trim_end_matches('/'));
        let view = rest_hold::fetch_markets(
            || exchange(&client, &url),
            &SavedHold::at(&data_dir),
            || now_timestamp_ns().unwrap_or_default(),
        )
        .await
        .map_err(|e| anyhow!("Phoenix market discovery failed: {e}"))?;
        let definitions =
            phoenix::resolve_exchange_markets(&view, &requests).map_err(|e| anyhow!(e))?;
        let markets = definitions
            .iter()
            .map(|def| {
                ensure!(
                    def.quote_lot_decimals == QUOTE_LOT_DECIMALS && def.quote == "USDC",
                    "unsupported Phoenix quote units for {}",
                    def.instrument
                );
                ensure!(safe_symbol(&def.venue_symbol), "unsupported Phoenix symbol");
                Ok(MarketConfig {
                    venue_symbol: def.venue_symbol.clone(),
                    instrument_symbol: def.symbol().to_owned(),
                    definition_json: serde_json::to_string(def)?,
                    units: MarketUnits::of(def),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            data_dir,
            api_url,
            ws_url,
            markets,
            run_seconds: run_seconds_env()?,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            stats_silence: Duration::from_secs(silence),
            anchor_request_gap: gap.map(Duration::from_millis),
        })
    }
}

/// Phoenix venue symbols are used as REST path components and saved filenames.
pub(super) fn safe_symbol(symbol: &str) -> bool {
    !matches!(symbol, "" | "." | "..")
        && symbol
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
}
