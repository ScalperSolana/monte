//! The one websocket a Phoenix recorder reads, and the subscriptions it
//! holds on it.
//!
//! Every market's `l2Book` and `trades` subscriptions share one socket, with
//! one `marketStatsV2` subscription naming every market. The server acks
//! each with a `subscriptionStatus` frame (a 30-minute capture held 18
//! subscriptions on one socket, all acked, none refused). A book or trades
//! subscription the server does not ack in time, refuses, or acks twice
//! stops the recorder, as does any end of the socket: Phoenix answers a
//! Close with a TCP reset, and the recorder exits either way so the service
//! manager restarts it. The `marketStatsV2` subscription only feeds
//! funding: a market it does not cover has no funding recorded and is asked
//! for again (see [`super::stats_coverage`]), and the book goes on.

use super::parse::WireAck;
use crate::recorder_websocket::{ReceiveClock, RecorderWebSocket, connect_websocket};
use anyhow::{Context, Result, bail};
use futures_util::SinkExt;
use monte_venues::phoenix::VENUE;
use serde_json::json;
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

/// How long connecting may take, and then, separately, the acks of every
/// subscribe.
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 15 });

/// The execution band of every `l2Book` subscription, named in each events
/// segment's header as `execution_band`: `bypassExecutionBand` is never
/// sent, so images are those the commodities after-hours execution band
/// filters. An image that says it bypasses the band stops the recorder.
pub(super) const EXECUTION_BAND: &str = "filtered";

/// The per-market channels the recorder subscribes. The one
/// `marketStatsV2` subscription, for every market at once, is sent by
/// [`Channel::stats_subscribe_message`] and tracked apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Channel {
    /// Whole book images, `bypassExecutionBand` unset.
    L2Book,
    Trades,
}

impl Channel {
    fn name(self) -> &'static str {
        match self {
            Self::L2Book => "l2Book",
            Self::Trades => "trades",
        }
    }

    /// The `marketStatsV2` subscribe, naming every market in `symbols`
    /// (Rise SDK `MarketStatsV2` subscription request).
    pub(super) fn stats_subscribe_message(symbols: &[String]) -> String {
        json!({
            "type": "subscribe",
            "subscription": {"channel": "marketStatsV2", "symbols": symbols},
        })
        .to_string()
    }

    /// The `marketStatsV2` unsubscribe of the stream naming exactly
    /// `symbols` (Rise SDK `ClientMessage::Unsubscribe`).
    pub(super) fn stats_unsubscribe_message(symbols: &[String]) -> String {
        json!({
            "type": "unsubscribe",
            "subscription": {"channel": "marketStatsV2", "symbols": symbols},
        })
        .to_string()
    }

    /// The subscribe request. The book channel names its market `coin`, the
    /// trades channel `symbol` (Rise SDK 0.21.2 `SubscriptionRequest`).
    pub(super) fn subscribe_message(self, symbol: &str) -> String {
        let subscription = match self {
            Self::L2Book => json!({"channel": "l2Book", "coin": symbol}),
            Self::Trades => json!({"channel": "trades", "symbol": symbol}),
        };
        json!({"type": "subscribe", "subscription": subscription}).to_string()
    }
}

/// The book and trades subscriptions sent on the socket that are not acked
/// yet: every one must be acked in time, since the recorder exists for them.
/// The `marketStatsV2` subscription only feeds funding; its acks are read by
/// [`super::stats_coverage`], market by market, and never stop the
/// recorder.
pub(super) struct Subscriptions {
    pending: Vec<(Channel, String)>,
    sent_at: Instant,
}

impl Subscriptions {
    /// Send an `l2Book` and a `trades` subscribe for each of `symbols`, then
    /// one `marketStatsV2` subscribe for all of them.
    pub(super) async fn subscribe(ws: &mut RecorderWebSocket, symbols: &[String]) -> Result<Self> {
        let mut pending = Vec::with_capacity(symbols.len() * 2);
        for symbol in symbols {
            for channel in [Channel::L2Book, Channel::Trades] {
                ws.send(Message::Text(channel.subscribe_message(symbol).into()))
                    .await
                    .with_context(|| {
                        format!("failed to subscribe {VENUE} {} {symbol}", channel.name())
                    })?;
                pending.push((channel, symbol.clone()));
            }
        }
        subscribe_stats(ws, symbols).await?;
        Ok(Self::sent(pending))
    }

    /// Book and trades subscriptions `pending`, just sent.
    pub(super) fn sent(pending: Vec<(Channel, String)>) -> Self {
        Self {
            pending,
            sent_at: Instant::now(),
        }
    }

    /// Take a book or trades ack off the pending list. One that is not
    /// `subscribed`, or that names a subscription not pending, is an error.
    /// `marketStatsV2` acks are read by the caller, not here.
    pub(super) fn acknowledge(&mut self, ack: &WireAck<'_>) -> Result<()> {
        let channel = match &*ack.subscription.channel {
            "l2Book" => Channel::L2Book,
            "trades" => Channel::Trades,
            other => bail!("{VENUE} acked a {other:?} subscription, which was never sent"),
        };
        let market = ack.subscription.market().unwrap_or_default();
        if &*ack.status != "subscribed" {
            bail!(
                "{VENUE} {} {market} subscription status {:?}",
                channel.name(),
                &*ack.status
            );
        }
        let Some(at) = self
            .pending
            .iter()
            .position(|(sent, symbol)| *sent == channel && symbol == market)
        else {
            bail!(
                "{VENUE} acked {} {market:?}, which is not awaiting an ack",
                channel.name()
            );
        };
        // In order, so a missing ack is named in the order it was sent.
        self.pending.remove(at);
        Ok(())
    }

    /// Whether every book and trades subscription is acked.
    pub(super) fn book_and_trades_acked(&self) -> bool {
        self.pending.is_empty()
    }

    /// Fail once [`HANDSHAKE_TIMEOUT`] has passed with a book or trades ack
    /// missing.
    pub(super) fn check_deadline(&self) -> Result<()> {
        if let Some((channel, symbol)) = self.pending.first()
            && self.sent_at.elapsed() > HANDSHAKE_TIMEOUT
        {
            bail!(
                "{VENUE} {} {symbol} subscription not acked within {}s ({} unacked)",
                channel.name(),
                HANDSHAKE_TIMEOUT.as_secs(),
                self.pending.len()
            );
        }
        Ok(())
    }
}

/// Send a `marketStatsV2` subscribe naming exactly `symbols`.
pub(super) async fn subscribe_stats(ws: &mut RecorderWebSocket, symbols: &[String]) -> Result<()> {
    ws.send(Message::Text(
        Channel::stats_subscribe_message(symbols).into(),
    ))
    .await
    .with_context(|| {
        format!(
            "failed to subscribe {VENUE} marketStatsV2 for {}",
            symbols.join(",")
        )
    })
}

/// Send a `marketStatsV2` unsubscribe naming exactly `symbols`: it stops
/// the stream of the subscribe that named the same markets, and nothing
/// else. Phoenix acks it whatever it names.
pub(super) async fn unsubscribe_stats(
    ws: &mut RecorderWebSocket,
    symbols: &[String],
) -> Result<()> {
    ws.send(Message::Text(
        Channel::stats_unsubscribe_message(symbols).into(),
    ))
    .await
    .with_context(|| {
        format!(
            "failed to unsubscribe {VENUE} marketStatsV2 for {}",
            symbols.join(",")
        )
    })
}

/// Connect within [`HANDSHAKE_TIMEOUT`].
pub(super) async fn connect(ws_url: &str) -> Result<(RecorderWebSocket, ReceiveClock)> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_websocket(ws_url))
        .await
        .with_context(|| format!("{VENUE} websocket connection timed out"))?
        .with_context(|| format!("failed to connect {VENUE} websocket {ws_url}"))
}
