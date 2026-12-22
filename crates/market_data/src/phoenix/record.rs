//! Book images and trades: each archived to the market's events stream and
//! added to its live envelope.

use super::book_freshness::Expiry;
use super::book_order::{BookKey, Placed, ShowKey};
use super::parse::{
    BadBook, NormalizedBook, PhoenixTradeExtra, WireBook, WireTrades, WireU64, book_key,
    normalize_book, normalize_trade, seconds_to_ns,
};
use super::{MarketRuntime, worth_logging};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload};
use anyhow::{Result, bail};
use apache_avro::types::Value;
use monte_venues::phoenix::VENUE;
use tokio::time::Instant;

pub(super) type PhoenixPayload = LevelPayload<PhoenixTradeExtra>;

/// Archive and publish one book image. An image that steps back in
/// `(slot, slotIndex)` (see `super::book_order`) is dropped before it takes
/// a publisher sequence, so no sequence goes unpublished. A crossed image,
/// or one with a level that is off the grid, not positive or out of order,
/// is archived and published as an empty book, so consumers unseed until
/// the next image: one bad image stops neither its market nor the others.
/// Its execution band was checked as it was parsed. Whether the image was
/// accepted (taken in order), which alone makes the book fresh.
pub(super) fn record_book(
    market: &mut MarketRuntime,
    book: &WireBook<'_>,
    received_ns: i64,
) -> Result<bool> {
    let Some((key, timestamp_ns)) = take_book(market, book.slot, book.slot_index, book.timestamp)?
    else {
        return Ok(false);
    };
    let (bids, asks) = match normalize_book(book, market.config.units) {
        Ok(NormalizedBook::Valid { bids, asks }) => (bids, asks),
        Ok(NormalizedBook::Crossed { best_bid, best_ask }) => {
            market.crossed_books += 1;
            if worth_logging(market.crossed_books) {
                eprintln!(
                    "{VENUE} {}: crossed image at {} (best bid {best_bid}, best ask {best_ask}); publishing an empty book so consumers unseed ({} so far)",
                    market.config.venue_symbol,
                    ShowKey(key),
                    market.crossed_books
                );
            }
            (Vec::<Level>::new(), Vec::<Level>::new())
        }
        Err(err) => {
            unseed_bad_book(market, key, &format!("{err:#}"));
            (Vec::<Level>::new(), Vec::<Level>::new())
        }
    };
    image_accepted(market, !bids.is_empty() || !asks.is_empty());
    record_event(
        market,
        LevelPayload::Snapshot { bids, asks },
        key,
        timestamp_ns,
        received_ns,
    );
    Ok(true)
}

/// Note an accepted image on the market's clocks, and say when it seeds a
/// book a limit had unseeded.
fn image_accepted(market: &mut MarketRuntime, has_levels: bool) {
    if let Some(unseeded_for) = market.freshness.image(Instant::now(), has_levels) {
        eprintln!(
            "{VENUE} {}: a fresh image seeds the book again after {:.1}s unseeded ({} times so far)",
            market.config.venue_symbol,
            unseeded_for.as_secs_f64(),
            market.freshness.restored
        );
    }
}

/// Archive and publish an empty book for a market whose book went stale,
/// so consumers unseed it until its next image. The row has no venue
/// event: it carries slot 0, no slot index, and its receive time as its
/// venue time, and comes after the market's last row.
pub(super) fn unseed_stale_book(market: &mut MarketRuntime, expiry: Expiry, now_ns: i64) {
    let received_ns = now_ns.max(market.last_received_ns.saturating_add(1));
    let freshness = &market.freshness;
    let (count, reason) = match expiry {
        Expiry::NoImage(age) => (
            freshness.no_image,
            format!(
                "no image in {:.1}s, {}",
                age.as_secs_f64(),
                freshness.last_trade().map_or_else(
                    || "no trade this run".to_owned(),
                    |at| format!("last trade {:.1}s ago", at.elapsed().as_secs_f64())
                )
            ),
        ),
        Expiry::TradeWithoutImage(waited) => (
            freshness.trade_without_image,
            format!(
                "a trade {:.1}s ago and no image since",
                waited.as_secs_f64()
            ),
        ),
    };
    if worth_logging(count) {
        eprintln!(
            "{VENUE} {}: WARNING: book stale ({reason}); publishing an empty book so consumers unseed until the next image ({count} such so far)",
            market.config.venue_symbol
        );
    }
    record_event(market, empty_book(), RECORDER_KEY, received_ns, received_ns);
}

/// The key of an empty book the recorder makes, which no venue image has.
const RECORDER_KEY: BookKey = (0, None);

fn empty_book() -> PhoenixPayload {
    LevelPayload::Snapshot {
        bids: Vec::new(),
        asks: Vec::new(),
    }
}

/// What the market's book limits did this run, if anything.
pub(super) fn freshness_report(market: &MarketRuntime) -> Option<String> {
    let freshness = &market.freshness;
    if freshness.no_image == 0 && freshness.trade_without_image == 0 {
        return None;
    }
    let limits = freshness.limits();
    let show = |limit: Option<tokio::time::Duration>| {
        limit.map_or_else(|| "off".to_owned(), |limit| format!("{}s", limit.as_secs()))
    };
    Some(format!(
        "{VENUE} {}: unseeded a stale book {} times for no image (limit {}) and {} times for a trade no image followed (limit {}); an image seeded it again {} times{}",
        market.config.venue_symbol,
        freshness.no_image,
        show(limits.max_age),
        freshness.trade_without_image,
        show(limits.after_trade),
        freshness.restored,
        if freshness.expired() {
            "; still unseeded at exit"
        } else {
            ""
        }
    ))
}

/// Archive and publish an image whose levels could not be read as an empty
/// book, as [`record_book`] does one with a bad level.
pub(super) fn record_unreadable_book(
    market: &mut MarketRuntime,
    book: &BadBook<'_>,
    received_ns: i64,
) -> Result<bool> {
    let Some((key, timestamp_ns)) = take_book(market, book.slot, book.slot_index, book.timestamp)?
    else {
        return Ok(false);
    };
    unseed_bad_book(market, key, &book.error);
    image_accepted(market, false);
    record_event(market, empty_book(), key, timestamp_ns, received_ns);
    Ok(true)
}

/// An image's key and venue time, or `None` when it steps back in
/// `(slot, slotIndex)` and is dropped. Dropped images and images without an
/// index are counted and logged sparingly.
fn take_book(
    market: &mut MarketRuntime,
    slot: WireU64,
    slot_index: Option<WireU64>,
    timestamp: WireU64,
) -> Result<Option<(BookKey, i64)>> {
    let key = book_key(slot, slot_index)?;
    let timestamp_ns = seconds_to_ns(timestamp)?;
    let last = market.books.last();
    let placed = market.books.place(key);
    let symbol = &market.config.venue_symbol;
    if key.1.is_none() && worth_logging(market.books.unindexed) {
        eprintln!(
            "{VENUE} {symbol}: book image at slot {} has no slotIndex; {} ({} so far)",
            key.0,
            match placed {
                Placed::Unordered => "its order in the slot is unknown, so it is taken as it came",
                Placed::After => "a newer slot orders it",
                Placed::Behind => "it is in an older slot",
            },
            market.books.unindexed
        );
    }
    if placed == Placed::Behind {
        if worth_logging(market.books.stale) {
            eprintln!(
                "{VENUE} {symbol}: dropped a book image at (slot, slotIndex) {}, behind {} ({} so far)",
                ShowKey(key),
                last.map_or_else(String::new, |last| ShowKey(last).to_string()),
                market.books.stale
            );
        }
        return Ok(None);
    }
    Ok(Some((key, timestamp_ns)))
}

/// Count and log (sparingly) an image recorded as an empty book because a
/// level could not be read.
fn unseed_bad_book(market: &mut MarketRuntime, key: BookKey, error: &str) {
    market.bad_books += 1;
    if worth_logging(market.bad_books) {
        eprintln!(
            "{VENUE} {}: image at {} has a bad level; publishing an empty book so consumers unseed ({} so far): {error}",
            market.config.venue_symbol,
            ShowKey(key),
            market.bad_books
        );
    }
}

/// Archive and publish each trade of a `trades` message, after checking
/// that its sequence number follows the last one on this connection.
/// Whether it held a trade: an empty array refreshes nothing.
pub(super) fn record_trades(
    market: &mut MarketRuntime,
    trades: &WireTrades<'_>,
    received_ns: i64,
) -> Result<bool> {
    for wire in &trades.trades {
        if *wire.symbol != *trades.symbol {
            bail!(
                "{VENUE} {} trades message holds a {} trade",
                &*trades.symbol,
                &*wire.symbol
            );
        }
        let trade = normalize_trade(wire, market.config.units)?;
        if let Some(last) = market.last_trade
            && last.checked_add(1) != Some(trade.sequence)
        {
            bail!(
                "{VENUE} {} trade sequence went from {last} to {}: trades were missed or repeated",
                market.config.venue_symbol,
                trade.sequence
            );
        }
        market.last_trade = Some(trade.sequence);
        market.freshness.trade(Instant::now());
        record_event(
            market,
            LevelPayload::Trade {
                side: trade.side,
                price: trade.price,
                size: trade.size,
                trade_id: trade.sequence.to_string(),
                extra: trade.extra,
            },
            (trade.key.0, Some(trade.key.1)),
            trade.timestamp_ns,
            received_ns,
        );
    }
    Ok(!trades.trades.is_empty())
}

/// Add one event to the market's live envelope and hold its archive row.
/// Every event of one socket read joins one envelope, as replay merges the
/// rows of one receive time into one packet. Events of different venue
/// seconds share it: Phoenix is not sequence gated, so a consumer reads no
/// venue time from the envelope (the envelope's is its latest event's), and
/// splitting would make one replay packet two live ones.
///
/// A run's first event for a market, when it is a trade, comes after an
/// empty book in the same envelope: depth from before the run is unknown
/// until the market's first image, live as in replay, and the empty book
/// takes no publisher sequence of its own.
fn record_event(
    market: &mut MarketRuntime,
    payload: PhoenixPayload,
    key: BookKey,
    timestamp_ns: i64,
    received_ns: i64,
) {
    if !market.freshness.started {
        market.freshness.started = true;
        if matches!(payload, LevelPayload::Trade { .. }) {
            record_event(market, empty_book(), RECORDER_KEY, received_ns, received_ns);
        }
    }
    market.last_received_ns = received_ns;
    let updates = payload.live_updates(ArchivedTradeSide::Aggressor);
    let sequence_number = market.live.add(timestamp_ns, received_ns, None, updates);
    let symbol = market.config.instrument_symbol.clone();
    market.writer.hold_with(received_ns, move || {
        encode_avro_event(
            sequence_number,
            timestamp_ns,
            received_ns,
            symbol,
            key,
            payload,
        )
    });
}

pub(super) fn encode_avro_event(
    sequence_number: i64,
    timestamp_ns: i64,
    received_ns: i64,
    symbol: String,
    (slot, slot_index): BookKey,
    payload: PhoenixPayload,
) -> Value {
    Value::Record(vec![
        ("eventType".to_owned(), payload.event_type()),
        ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
        ("timestampNs".to_owned(), Value::Long(timestamp_ns)),
        ("receivedTimestampNs".to_owned(), Value::Long(received_ns)),
        ("symbol".to_owned(), Value::String(symbol)),
        // `book_key` and `slot_key` checked both fit.
        ("slot".to_owned(), Value::Long(slot as i64)),
        (
            "slotIndex".to_owned(),
            match slot_index {
                Some(index) => Value::Union(1, Box::new(Value::Int(index as i32))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        ("payload".to_owned(), payload.to_avro()),
    ])
}
