//! Phoenix Perpetuals market definitions: what a market is, looked up from
//! the venue's public REST API, and the instrument ID every installation
//! gives it.
//!
//! A host names the markets it wants by Phoenix's own symbol, spelled
//! exactly as Phoenix spells it: `SOL`, `BTC`, `kBONK`, `GOLD`, `EURUSD`.
//! Everything else is derived here, as for Hyperliquid, so a host never
//! configures a name and two installations sharing a bucket always agree on
//! one.
//!
//! The naming rule: every Phoenix market is a perpetual margined and quoted
//! in USDC, named base, `USDC`, `P`, with the base uppercased and kept to
//! ASCII letters and digits: `SOL` is `PHOENIX.SOLUSDCP`, `kBONK` is
//! `PHOENIX.KBONKUSDCP` (as Hyperliquid names `kPEPE` `KPEPEUSDCP`), and
//! `EURUSD` is `PHOENIX.EURUSDUSDCP`. The rule has no exceptions; a test runs
//! every market Phoenix listed on 2026-12-18 through it and finds no two
//! sharing a name.
//!
//! Units, from `GET /v1/view/exchange/markets` (the Rise SDK's
//! `ExchangeMarketConfig`, `rust/types/src/exchange.rs`, 0.21.2): a quote lot
//! is `10^-6` USDC and a base lot is `10^-baseLotsDecimals` base units, so one
//! tick is `tickSize` quote lots per base lot and the price step is
//! `tickSize * 10^(baseLotsDecimals - 6)` USDC per base unit. `baseLotsDecimals`
//! may be negative: `kBONK` (tickSize 100, baseLotsDecimals -2) steps its
//! price by 0.000001 and its size by 100. Steps are computed in integers and
//! kept as decimal strings, never through floats.

use crate::market_rest::{DistinctNames, get_text_or_status, instrument_symbol, symbol_part};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeSet;

/// The instrument ID prefix.
pub const VENUE: &str = "PHOENIX";
/// The production REST API origin.
pub const DEFAULT_API_URL: &str = "https://perp-api.phoenix.trade";
/// The production public WebSocket.
pub const DEFAULT_WS_URL: &str = "wss://perp-api.phoenix.trade/v1/ws";
/// The REST path listing every market with its units and status.
pub const MARKETS_PATH: &str = "/v1/view/exchange/markets";
/// What every Phoenix perpetual is margined and quoted in.
pub const QUOTE: &str = "USDC";
/// A quote lot is `10^-QUOTE_LOT_DECIMALS` USDC.
pub const QUOTE_LOT_DECIMALS: i32 = 6;
/// The `marketStatus` of a market that trades normally.
pub const ACTIVE_STATUS: &str = "active";
/// The `marketStatus` of a market that takes only resting orders. Its book
/// is still live and changes, so it is recorded.
pub const POST_ONLY_STATUS: &str = "postOnly";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one Phoenix market's recording, as the REST API
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PHOENIX.<SYMBOL>USDCP`.
    pub instrument: String,
    /// The market's symbol exactly as Phoenix spells it (`SOL`, `kBONK`): the
    /// native ID a host lists and the websocket subscribes with.
    pub venue_symbol: String,
    /// Phoenix's numeric asset ID (`SOL` is 0).
    pub asset_id: u32,
    /// The market's order book account on Solana, base58.
    pub market_pubkey: String,
    /// The traded asset: the venue symbol, as Phoenix spells it.
    pub base: String,
    /// Always [`QUOTE`].
    pub quote: String,
    /// One price tick in quote lots per base lot: Phoenix's `tickSize`.
    /// Named for its unit, as other venues' `tick_size` is a decimal price.
    pub tick_size_quote_lots: u64,
    /// A base lot is `10^-base_lots_decimals` base units; may be negative.
    pub base_lots_decimals: i8,
    /// The price step in USDC per base unit, as a decimal string (`"0.01"`).
    pub price_tick: String,
    /// The size step in base units, as a decimal string (`"0.01"`, `"100"`).
    pub quantity_step: String,
    /// Phoenix's asset class (`crypto`, `equities`, `commodities`); absent
    /// where Phoenix gives none, as for its FX markets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `SOLUSDCP`.
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }

    /// The market's directory under `phoenix/events/`: the canonical symbol,
    /// `SOLUSDCP`, as QFEX, ATLAS and Travix name theirs. The venue symbol
    /// would put mixed case (`kBONK`) in a path.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

/// One market of the `GET /v1/view/exchange/markets` response, borrowing
/// its strings from the body. Only what a definition needs is read; the
/// venue's other fields are ignored, so a field Phoenix adds breaks nothing.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMarket<'a> {
    #[serde(borrow)]
    pub symbol: Cow<'a, str>,
    #[serde(deserialize_with = "lenient_integer")]
    pub asset_id: u32,
    /// `active`, `postOnly`, `paused`, `closed`, `tombstoned` or
    /// `uninitialized` (the SDK's `MarketStatus`). Kept as text so a status
    /// added later refuses only its own market, not the whole list.
    #[serde(borrow)]
    pub market_status: Cow<'a, str>,
    #[serde(borrow, default)]
    pub metadata: Option<ApiMarketMetadata<'a>>,
    #[serde(borrow)]
    pub market_pubkey: Cow<'a, str>,
    #[serde(deserialize_with = "lenient_integer")]
    pub tick_size: u64,
    #[serde(deserialize_with = "lenient_integer")]
    pub base_lots_decimals: i8,
}

/// An integer sent as a JSON number or as its decimal string (`100` or
/// `"100"`), as Phoenix's SDK accepts either; anything that does not fit
/// the field is refused.
fn lenient_integer<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: TryFrom<u64> + TryFrom<i64>,
{
    struct Visitor<T>(std::marker::PhantomData<T>);

    impl<T: TryFrom<u64> + TryFrom<i64>> serde::de::Visitor<'_> for Visitor<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("an integer or its decimal string")
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<T, E> {
            T::try_from(value).map_err(|_| E::custom(format!("{value} is out of range")))
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<T, E> {
            T::try_from(value).map_err(|_| E::custom(format!("{value} is out of range")))
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<T, E> {
            let digits = value.strip_prefix('-').unwrap_or(value);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(E::custom(format!("{value:?} is not an integer")));
            }
            match value.parse::<i64>() {
                Ok(signed) => self.visit_i64(signed),
                Err(_) => value
                    .parse::<u64>()
                    .map_err(|_| E::custom(format!("{value:?} is out of range")))
                    .and_then(|unsigned| self.visit_u64(unsigned)),
            }
        }
    }

    deserializer.deserialize_any(Visitor(std::marker::PhantomData))
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMarketMetadata<'a> {
    #[serde(borrow, default)]
    pub asset_class: Option<Cow<'a, str>>,
}

/// Parse a `GET /v1/view/exchange/markets` body, every entry of it.
pub fn parse_markets(body: &str) -> Result<Vec<ApiMarket<'_>>, String> {
    serde_json::from_str(body).map_err(|error| format!("bad {VENUE} markets response: {error}"))
}

/// The entries of a `GET /v1/view/exchange/markets` body that matter for
/// some requested symbols, read one by one.
#[derive(Debug, Default)]
pub struct MarketList<'a> {
    /// Every readable entry whose symbol is requested, or differs from one
    /// only in case (for the "symbols are case-sensitive" hint).
    pub markets: Vec<ApiMarket<'a>>,
    /// Requested symbols listed only in entries that could not be read, and
    /// why.
    pub unreadable: Vec<(String, String)>,
}

/// Parse a `GET /v1/view/exchange/markets` body for `symbols`: only the
/// entries for those symbols are read in full, so an odd entry for another
/// market, or one requested entry Phoenix changed the shape of, fails
/// nothing but that market. Fails only when the body is not a JSON array.
pub fn parse_requested_markets<'a>(
    body: &'a str,
    symbols: &[String],
) -> Result<MarketList<'a>, String> {
    #[derive(Deserialize)]
    struct Listed<'a> {
        #[serde(borrow)]
        symbol: Cow<'a, str>,
    }

    let entries: Vec<&'a serde_json::value::RawValue> = serde_json::from_str(body)
        .map_err(|error| format!("bad {VENUE} markets response: {error}"))?;
    let mut list = MarketList::default();
    for entry in entries {
        let Ok(listed) = serde_json::from_str::<Listed<'_>>(entry.get()) else {
            continue;
        };
        let Some(requested) = symbols
            .iter()
            .find(|symbol| symbol.eq_ignore_ascii_case(&listed.symbol))
        else {
            continue;
        };
        match serde_json::from_str::<ApiMarket<'a>>(entry.get()) {
            Ok(market) => list.markets.push(market),
            Err(error) if *requested == listed.symbol => list
                .unreadable
                .push((listed.symbol.into_owned(), error.to_string())),
            Err(_) => {}
        }
    }
    Ok(list)
}

/// The instrument ID of the Phoenix market `venue_symbol`: `PHOENIX.SOLUSDCP`.
pub fn instrument_id(venue_symbol: &str) -> Result<String, String> {
    let base = symbol_part(VENUE, venue_symbol)?;
    Ok(format!("{VENUE}.{base}{QUOTE}P"))
}

/// The markets [`resolve`] found recordable, and why it skipped the others.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    /// The definitions of the recordable requested markets, in request
    /// order.
    pub definitions: Vec<MarketDefinition>,
    /// One line for each requested market left out.
    pub skipped: Vec<String>,
}

/// The definitions of `symbols`, in order, from the markets Phoenix lists.
///
/// A market Phoenix does not list (symbols are case-sensitive), one neither
/// `active` nor `postOnly` (paused, closed, delisted), or one whose units
/// cannot be read is skipped and named in [`Resolved::skipped`], so one
/// market the venue has paused or delisted does not stop the others being
/// recorded. Fails only for an empty request, a symbol requested twice, two
/// symbols given one name, or when no market is left.
pub fn resolve(symbols: &[String], markets: &[ApiMarket<'_>]) -> Result<Resolved, String> {
    resolve_list(
        symbols,
        &MarketList {
            markets: markets.to_vec(),
            unreadable: Vec::new(),
        },
    )
}

/// [`resolve`] from a [`MarketList`]: a requested symbol listed only in an
/// unreadable entry is skipped with the reason.
pub fn resolve_list(symbols: &[String], list: &MarketList<'_>) -> Result<Resolved, String> {
    let markets = list.markets.as_slice();
    if symbols.is_empty() {
        return Err(format!("{VENUE} recorded instruments must not be empty"));
    }
    let mut requested = BTreeSet::new();
    let mut names = DistinctNames::new("Phoenix markets");
    let mut resolved = Resolved {
        definitions: Vec::with_capacity(symbols.len()),
        skipped: Vec::new(),
    };
    for symbol in symbols {
        if !requested.insert(symbol.as_str()) {
            return Err(format!("{VENUE} market {symbol} is listed twice"));
        }
        let definition = match find_market(symbol, markets).and_then(definition) {
            Ok(definition) => definition,
            Err(reason) => {
                let reason = match list.unreadable.iter().find(|(name, _)| name == symbol) {
                    Some((_, error)) if !markets.iter().any(|market| market.symbol == *symbol) => {
                        format!("{VENUE} lists {symbol} in an entry that cannot be read: {error}")
                    }
                    _ => reason,
                };
                resolved.skipped.push(reason);
                continue;
            }
        };
        names.insert(&definition.instrument, symbol)?;
        resolved.definitions.push(definition);
    }
    if resolved.definitions.is_empty() {
        return Err(format!(
            "{VENUE} has no requested market left to record: {}",
            resolved.skipped.join("; ")
        ));
    }
    Ok(resolved)
}

/// How much a listed market is preferred when Phoenix lists its symbol more
/// than once: an active one first, then a post-only one.
fn status_rank(market: &ApiMarket<'_>) -> u8 {
    match market.market_status.as_ref() {
        ACTIVE_STATUS => 0,
        POST_ONLY_STATUS => 1,
        _ => 2,
    }
}

fn find_market<'m, 'a>(
    symbol: &str,
    markets: &'m [ApiMarket<'a>],
) -> Result<&'m ApiMarket<'a>, String> {
    if let Some(market) = markets
        .iter()
        .filter(|market| market.symbol == symbol)
        .min_by_key(|market| status_rank(market))
    {
        return Ok(market);
    }
    let hint = markets
        .iter()
        .find(|market| market.symbol.eq_ignore_ascii_case(symbol))
        .filter(|market| crate::asset_symbol::validate(VENUE, &market.symbol).is_ok())
        .map(|market| {
            format!(
                " (symbols are case-sensitive: Phoenix lists {})",
                market.symbol
            )
        })
        .unwrap_or_default();
    Err(format!("{VENUE} lists no market {symbol}{hint}"))
}

/// The definition of one listed market, refusing one that is neither
/// `active` nor `postOnly` or whose units are not a positive price and size
/// step.
pub fn definition(market: &ApiMarket<'_>) -> Result<MarketDefinition, String> {
    let symbol = market.symbol.as_ref();
    let instrument = instrument_id(symbol)?;
    if status_rank(market) > 1 {
        let status = match market.market_status.as_ref() {
            known @ ("uninitialized" | "paused" | "closed" | "tombstoned") => known,
            _ => "an unknown status",
        };
        return Err(format!(
            "{VENUE} market {symbol} is neither {ACTIVE_STATUS} nor {POST_ONLY_STATUS} ({status}), so it cannot be recorded"
        ));
    }
    if !is_base58_pubkey(&market.market_pubkey) {
        return Err(format!(
            "{VENUE} market {symbol} has a malformed marketPubkey"
        ));
    }
    if market.tick_size == 0 {
        return Err(format!("{VENUE} market {symbol} has a zero tickSize"));
    }
    let decimals = i32::from(market.base_lots_decimals);
    let price_tick = scaled_decimal(market.tick_size, decimals - QUOTE_LOT_DECIMALS)
        .ok_or_else(|| format!("{VENUE} market {symbol} price step overflows"))?;
    let quantity_step = scaled_decimal(1, -decimals)
        .ok_or_else(|| format!("{VENUE} market {symbol} size step overflows"))?;
    let asset_class = match market
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.asset_class.as_deref())
    {
        Some(class) => {
            crate::asset_symbol::validate(VENUE, class)
                .map_err(|error| format!("{VENUE} market {symbol} asset class: {error}"))?;
            Some(class.to_owned())
        }
        None => None,
    };
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        venue_symbol: symbol.to_owned(),
        asset_id: market.asset_id,
        market_pubkey: market.market_pubkey.as_ref().to_owned(),
        base: symbol.to_owned(),
        quote: QUOTE.to_owned(),
        tick_size_quote_lots: market.tick_size,
        base_lots_decimals: market.base_lots_decimals,
        price_tick,
        quantity_step,
        asset_class,
    })
}

/// `mantissa * 10^exponent` as a plain decimal string with no trailing
/// zeros after the point (`(100, -4)` is `"0.01"`, `(1, 2)` is `"100"`), or
/// `None` if it does not fit a `u64`. Integer and string work only.
fn scaled_decimal(mantissa: u64, exponent: i32) -> Option<String> {
    let (mut mantissa, mut exponent) = (mantissa, exponent);
    while exponent < 0 && mantissa != 0 && mantissa % 10 == 0 {
        mantissa /= 10;
        exponent += 1;
    }
    if exponent >= 0 {
        let scale = 10u64.checked_pow(u32::try_from(exponent).ok()?)?;
        return Some(mantissa.checked_mul(scale)?.to_string());
    }
    let digits = mantissa.to_string();
    let fraction = usize::try_from(exponent.unsigned_abs()).ok()?;
    Some(if digits.len() > fraction {
        let (whole, part) = digits.split_at(digits.len() - fraction);
        format!("{whole}.{part}")
    } else {
        format!("0.{}{digits}", "0".repeat(fraction - digits.len()))
    })
}

/// A Solana public key as base58 text: 32 to 44 characters of the Bitcoin
/// alphabet (no `0`, `O`, `I`, `l`) that decode to exactly 32 bytes.
fn is_base58_pubkey(value: &str) -> bool {
    (32..=44).contains(&value.len()) && base58_decode(value).is_some_and(|bytes| bytes.len() == 32)
}

/// Decode Bitcoin-alphabet base58 to bytes, each leading `1` a zero byte, or
/// `None` for a character outside the alphabet.
fn base58_decode(value: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    let zeros = value.bytes().take_while(|&byte| byte == b'1').count();
    // The value past the leading zeros, little-endian base 256.
    let mut number: Vec<u8> = Vec::new();
    for byte in value.bytes().skip(zeros) {
        let mut carry = ALPHABET.iter().position(|&digit| digit == byte)? as u32;
        for limb in &mut number {
            carry += u32::from(*limb) * 58;
            *limb = carry as u8;
            carry >>= 8;
        }
        while carry > 0 {
            number.push(carry as u8);
            carry >>= 8;
        }
    }
    let mut bytes = vec![0; zeros];
    bytes.extend(number.iter().rev());
    Some(bytes)
}

/// Why [`fetch_definitions`] resolved no markets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchError {
    /// The API answered HTTP 429. `retry_after` is its `Retry-After` header
    /// as sent, unparsed, if it sent one.
    RateLimited {
        retry_after: Option<String>,
        message: String,
    },
    /// Anything else: no answer, another failed status, a body that does
    /// not parse, or a symbol that does not resolve.
    Failed(String),
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RateLimited { message, .. } | Self::Failed(message) => {
                formatter.write_str(message)
            }
        }
    }
}

impl std::error::Error for FetchError {}

/// Look `symbols` up with one `GET {api_url}/v1/view/exchange/markets` and
/// resolve them. A 429 is told apart from other failures, with its
/// `Retry-After`, so the caller can wait as long as the API asks.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    api_url: &str,
    symbols: &[String],
) -> Result<Resolved, FetchError> {
    let url = format!("{}{MARKETS_PATH}", api_url.trim_end_matches('/'));
    let body = get_text_or_status(http, VENUE, &url)
        .await
        .map_err(|failure| match failure.status {
            Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => FetchError::RateLimited {
                retry_after: failure.retry_after,
                message: failure.message,
            },
            _ => FetchError::Failed(failure.message),
        })?;
    parse_requested_markets(&body, symbols)
        .and_then(|list| resolve_list(symbols, &list))
        .map_err(FetchError::Failed)
}

#[cfg(test)]
#[path = "phoenix_tests.rs"]
mod tests;
