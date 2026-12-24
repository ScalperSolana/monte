//! The statistics recorder owns a separate connection so it can restart
//! without interrupting books or trades.
use crate::recorder_websocket::{ReceiveClock, RecorderWebSocket, connect_websocket};
use anyhow::{Context, Result};
use futures_util::SinkExt;
use monte_venues::phoenix::VENUE;
use serde_json::json;
use tokio::time::{Duration, timeout};
use tokio_tungstenite::tungstenite::Message;
/// Bound a stalled connection or subscription request.
pub(super) const HANDSHAKE_SECONDS: u64 = 15;

/// [`HANDSHAKE_SECONDS`], 2 s in tests.
pub(super) const HANDSHAKE_TIMEOUT: Duration =
    Duration::from_secs(if cfg!(test) { 2 } else { HANDSHAKE_SECONDS });

async fn send(ws: &mut RecorderWebSocket, op: &str, symbols: &[String]) -> Result<()> {
    let request = json!({
        "type": op,
        "subscription": {"channel": "marketStatsV2", "symbols": symbols},
    });
    timeout(
        HANDSHAKE_TIMEOUT,
        ws.send(Message::Text(request.to_string().into())),
    )
    .await
    .context("Phoenix statistics subscription timed out")?
    .with_context(|| format!("failed to {op} {VENUE} marketStatsV2"))
}
pub(super) async fn subscribe_stats(ws: &mut RecorderWebSocket, symbols: &[String]) -> Result<()> {
    send(ws, "subscribe", symbols).await
}
pub(super) async fn unsubscribe_stats(
    ws: &mut RecorderWebSocket,
    symbols: &[String],
) -> Result<()> {
    send(ws, "unsubscribe", symbols).await
}
pub(super) async fn connect(ws_url: &str) -> Result<(RecorderWebSocket, ReceiveClock)> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_websocket(ws_url))
        .await
        .with_context(|| format!("{VENUE} websocket connection timed out"))?
        .with_context(|| format!("failed to connect {VENUE} websocket {ws_url}"))
}
