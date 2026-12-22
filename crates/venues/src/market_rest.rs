//! What the market definition resolvers share: a JSON GET of a venue's public
//! API that keeps the venue's own error body, and the character rule every
//! instrument symbol follows.

/// GET `url` and parse its JSON body. A failed status reports the body,
/// where these venues say which symbol they refused. Some venues refuse a
/// request without a user agent, so this sends a generic one.
pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    venue: &str,
    url: &str,
) -> Result<T, String> {
    let body = get_text(http, venue, url).await?;
    serde_json::from_str(&body).map_err(|error| format!("bad {venue} response from {url}: {error}"))
}

/// GET `url` and return its body, as [`get_json`] does, for a caller that
/// parses into types borrowing from the body.
pub(crate) async fn get_text(
    http: &reqwest::Client,
    venue: &str,
    url: &str,
) -> Result<String, String> {
    get_text_or_status(http, venue, url)
        .await
        .map_err(|failure| failure.message)
}

/// A GET that failed, as [`get_text_or_status`] reports it.
#[derive(Debug)]
pub(crate) struct RestFailure {
    /// The text [`get_text`] reports for the same failure.
    pub(crate) message: String,
    /// The status, when the venue answered with one that is not a success.
    pub(crate) status: Option<reqwest::StatusCode>,
    /// The `Retry-After` header as the venue sent it, unparsed, when it
    /// answered with one.
    pub(crate) retry_after: Option<String>,
}

/// [`get_text`], keeping the status and the `Retry-After` header of a
/// failed answer, for a caller that honours a rate limit.
pub(crate) async fn get_text_or_status(
    http: &reqwest::Client,
    venue: &str,
    url: &str,
) -> Result<String, RestFailure> {
    let failed = |message: String| RestFailure {
        message,
        status: None,
        retry_after: None,
    };
    let response = http
        .get(url)
        .header(reqwest::header::USER_AGENT, "monte-market-data")
        .send()
        .await
        .map_err(|error| failed(format!("{venue} request {url} failed: {error}")))?;
    let status = response.status();
    let retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    let body = response
        .text()
        .await
        .map_err(|error| failed(format!("{venue} request {url} failed: {error}")))?;
    if !status.is_success() {
        return Err(RestFailure {
            message: format!("{venue} request {url} failed: {status}: {body}"),
            status: Some(status),
            retry_after,
        });
    }
    Ok(body)
}

/// Strict spelling for venues that use uppercase alphanumeric symbols.
pub(crate) fn is_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

/// Use a static field label so errors never include rejected metadata.
pub(crate) fn validate_symbol(field: &'static str, symbol: &str) -> Result<(), String> {
    let limit = crate::asset_symbol::MAX_BYTES;
    if symbol.len() > limit {
        return Err(format!("{field} exceeds {limit} bytes"));
    }
    if !is_symbol(symbol) {
        return Err(format!("{field} is not uppercase ASCII alphanumeric"));
    }
    Ok(())
}

/// The part of an instrument ID after its first dot, or the whole ID if it
/// has none: `BTCUSDT` for `BINANCE.BTCUSDT`.
pub(crate) fn instrument_symbol(instrument: &str) -> &str {
    instrument
        .split_once('.')
        .map_or(instrument, |(_, symbol)| symbol)
}

/// Format `10^-decimals` as a plain decimal string (e.g. `0` -> `"1"`, `2` -> `"0.01"`).
pub(crate) fn decimal_step(venue: &str, decimals: u32) -> Result<String, String> {
    if decimals == 0 {
        return Ok("1".to_string());
    }
    if decimals > 18 {
        return Err(format!("{venue} precision {decimals} exceeds 18 decimals"));
    }
    let mut s = String::with_capacity(decimals as usize + 2);
    s.push_str("0.");
    for _ in 1..decimals {
        s.push('0');
    }
    s.push('1');
    Ok(s)
}

pub(crate) fn parse_positive_decimal(raw: &str) -> Option<f64> {
    let value: f64 = raw.trim().parse().ok()?;
    (value.is_finite() && value > 0.0).then_some(value)
}

pub(crate) fn normalize_optional_positive(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    parse_positive_decimal(trimmed).map(|_| trimmed.to_string())
}

/// One part of an instrument symbol, from a venue's spelling.
pub(crate) use crate::evm::market_definition::symbol_part;

/// Refuses two markets resolving to one instrument ID.
pub(crate) use crate::evm::market_definition::DistinctNames;

#[cfg(test)]
mod tests {
    use super::*;

    /// A local server answering every request with `response`, a whole
    /// HTTP/1.1 response; returns its URL.
    async fn answer_with(response: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/markets", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await;
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        url
    }

    /// A refused GET keeps its status and `Retry-After` for the caller that
    /// asks, and [`get_text`] still reports the same text, so the venues
    /// that use it see no change.
    #[tokio::test]
    async fn a_refused_get_keeps_its_status_and_retry_after() {
        let url = answer_with(
            "HTTP/1.1 429 Too Many Requests\r\nretry-after: 90\r\ncontent-length: 4\r\nconnection: close\r\n\r\nslow",
        )
        .await;
        let http = reqwest::Client::new();
        let failure = get_text_or_status(&http, "TEST", &url).await.unwrap_err();
        assert_eq!(failure.status, Some(reqwest::StatusCode::TOO_MANY_REQUESTS));
        assert_eq!(failure.retry_after.as_deref(), Some("90"));
        let expected = format!("TEST request {url} failed: 429 Too Many Requests: slow");
        assert_eq!(failure.message, expected);
        assert_eq!(get_text(&http, "TEST", &url).await.unwrap_err(), expected);

        let url = answer_with(
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        )
        .await;
        let failure = get_text_or_status(&http, "TEST", &url).await.unwrap_err();
        assert_eq!(
            (
                failure.status.map(|status| status.as_u16()),
                failure.retry_after
            ),
            (Some(503), None)
        );

        let url =
            answer_with("HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]")
                .await;
        assert_eq!(get_text_or_status(&http, "TEST", &url).await.unwrap(), "[]");
    }

    #[test]
    fn strict_symbol_errors_identify_the_field_without_echoing_input() {
        let symbol = "A".repeat(64);
        validate_symbol("TEST base", &symbol).unwrap();
        let error = validate_symbol("TEST base", &format!("{symbol}A")).unwrap_err();
        assert_eq!(error, "TEST base exceeds 64 bytes");
        for invalid in ["", "lowercase", "<USD>"] {
            let error = validate_symbol("TEST quote", invalid).unwrap_err();
            assert_eq!(error, "TEST quote is not uppercase ASCII alphanumeric");
        }
    }

    #[test]
    fn decimal_step_formats_and_bounds_precision() {
        assert_eq!(decimal_step("Test", 0).unwrap(), "1");
        assert_eq!(decimal_step("Test", 2).unwrap(), "0.01");
        assert_eq!(decimal_step("Test", 18).unwrap(), "0.000000000000000001");
        assert!(decimal_step("Test", 19).is_err());
    }

    #[test]
    fn parse_and_normalize_positive_decimal() {
        assert_eq!(parse_positive_decimal(" 1.25 "), Some(1.25));
        assert_eq!(parse_positive_decimal("0"), None);
        assert_eq!(parse_positive_decimal("-1"), None);
        assert_eq!(parse_positive_decimal("NaN"), None);
        assert_eq!(parse_positive_decimal("inf"), None);
        assert_eq!(
            normalize_optional_positive(Some(" 0.5 ")).as_deref(),
            Some("0.5")
        );
        assert_eq!(normalize_optional_positive(Some("0")), None);
        assert_eq!(normalize_optional_positive(None), None);
    }
}
