use super::config::{RecordedMarket, refuse_unrecorded_asset_classes};
use super::parse::{
    MarketUnits, NormalizedBook, WireFrame, normalize_book, normalize_trade, parse_frame,
};
use super::record::{PhoenixPayload, encode_avro_event};
use super::run_from_env;
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload};
use crate::live_consume::parse_market_data_envelope;
use crate::live_publish::{LiveEnvelopeMeta, encode_envelope_payload};
use crate::recorder_common::now_timestamp_ns;
use crate::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use crate::test_env::{
    capturing_nats, run_until_done, segment_definition, segment_files, serve_json,
    with_recorder_env,
};
use apache_avro::types::Value;
use apache_avro::{Reader, Schema, Writer};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, Side};
use monte_engine::MarketDataPacket;
use monte_feed::FeedBookLevel;
use monte_venues::phoenix::{MarketDefinition, VENUE, parse_markets, resolve};
use serde_json::{Value as JsonValue, json};
use std::path::{Path, PathBuf};
use tokio::net::TcpListener;
use tokio::time::Duration;
use tokio_tungstenite::tungstenite::Message;

/// Raw frames captured from `wss://perp-api.phoenix.trade/v1/ws` on
/// 2026-12-18: `subscriptionStatus` acks, two `l2Book` images per market and
/// the `trades` messages of a 30-minute capture (SOL, BTC, ETH, ORCA,
/// from 04:26 UTC; trades with `numFills` 2 and with a builder fee), plus a
/// kBONK ack, image and trade captured at 06:55 UTC. Exchange, orderbook
/// and fills frames are left out: the recorder never subscribes them.
/// marketStatsV2 frames have their own fixture (`funding_tests.rs`).
const MESSAGES: &str = include_str!("../../../../tests/fixtures/phoenix/messages.jsonl");

/// Every market Phoenix's REST list gave on 2026-12-18.
pub(super) const MARKETS: &str =
    include_str!("../../../venues/src/testdata/phoenix_exchange_markets.json");

const SCHEMA: &str = include_str!("../../schemas/phoenix_market_event.avsc");

pub(super) fn definition(symbol: &str) -> MarketDefinition {
    resolve(&[symbol.to_owned()], &parse_markets(MARKETS).unwrap())
        .unwrap()
        .definitions
        .remove(0)
}

pub(super) fn units(symbol: &str) -> MarketUnits {
    MarketUnits::of(&definition(symbol))
}

fn frames() -> impl Iterator<Item = &'static str> {
    MESSAGES.lines().filter(|line| !line.is_empty())
}

pub(super) fn book_frame(
    symbol: &str,
    slot: u64,
    slot_index: u32,
    bids: &str,
    asks: &str,
) -> String {
    format!(
        r#"{{"channel":"l2Book","coin":"{symbol}","timestamp":1797567964,"slot":{slot},"slotIndex":{slot_index},"bids":{bids},"asks":{asks}}}"#
    )
}

pub(super) fn book(text: &str, symbol: &str) -> anyhow::Result<NormalizedBook> {
    match parse_frame(text)? {
        WireFrame::Book(book) => normalize_book(&book, units(symbol)),
        WireFrame::BadBook(book) => anyhow::bail!("{}", book.error),
        _ => panic!("not a book: {text}"),
    }
}

pub(super) fn trade_frame(
    symbol: &str,
    sequence: u64,
    slot: u64,
    side: &str,
    lots: (u64, u64),
) -> String {
    format!(
        r#"{{"channel":"trades","symbol":"{symbol}","trades":[{{"slot":"{slot}","slotIndex":7,"timestamp":"1797568336","symbol":"{symbol}","taker":"GV4AQvxvVXL5NMSYMzHdxrVT1BdPJAzW1nAXdqLJ5rMf","tradeSequenceNumber":"{sequence}","side":"{side}","baseLotsFilled":"{}","quoteLotsFilled":"{}","feeInQuoteLots":"10","baseAmount":1.0,"quoteAmount":1.0,"numFills":1}}]}}"#,
        lots.0, lots.1
    )
}

fn ack(channel: &str, key: &str, symbol: &str) -> String {
    format!(
        r#"{{"channel":"subscriptionStatus","status":"subscribed","subscription":{{"channel":"{channel}","{key}":"{symbol}"}},"clientId":"test"}}"#
    )
}

/// The acks of every subscribe, the `marketStatsV2` one naming its markets
/// in reverse, as the server may.
pub(super) fn acks(symbols: &[&str]) -> Vec<String> {
    let mut acks: Vec<String> = symbols
        .iter()
        .flat_map(|symbol| {
            [
                ack("l2Book", "coin", symbol),
                ack("trades", "marketSymbol", symbol),
            ]
        })
        .collect();
    let reversed: Vec<&str> = symbols.iter().rev().copied().collect();
    acks.push(stats_ack(&reversed));
    acks
}

pub(super) fn stats_ack(symbols: &[&str]) -> String {
    json!({
        "channel": "subscriptionStatus",
        "status": "subscribed",
        "subscription": {"channel": "marketStatsV2", "symbols": symbols},
        "clientId": "test",
    })
    .to_string()
}

fn trades_of(text: &str, symbol: &str) -> Vec<super::parse::NormalizedTrade> {
    let WireFrame::Trades(wire) = parse_frame(text).unwrap() else {
        panic!("not trades: {text}")
    };
    wire.trades
        .iter()
        .map(|trade| normalize_trade(trade, units(symbol)).unwrap())
        .collect()
}

// ---------------------------------------------------------------------------
// Parsing captured frames
// ---------------------------------------------------------------------------

/// Every captured frame parses; every image is a valid, ordered book on its
/// market's grid; every trade reads, with its price derived from its lots.
#[test]
fn captured_frames_parse_into_valid_books_and_trades() {
    let (mut books, mut trades, mut acked) = (0, 0, 0);
    for text in frames() {
        match parse_frame(text).unwrap() {
            WireFrame::Book(wire) => {
                let NormalizedBook::Valid { bids, asks } =
                    normalize_book(&wire, units(&wire.coin)).unwrap()
                else {
                    panic!("captured image crossed: {text}")
                };
                assert_eq!(bids.len(), wire.bids.len());
                assert_eq!(asks.len(), wire.asks.len());
                assert!(bids[0].price < asks[0].price, "{}", &*wire.coin);
                books += 1;
            }
            WireFrame::Trades(wire) => {
                for trade in &wire.trades {
                    let read = normalize_trade(trade, units(&wire.symbol)).unwrap();
                    assert!(read.price > 0.0 && read.size > 0.0);
                    trades += 1;
                }
            }
            WireFrame::Ack(_) => acked += 1,
            WireFrame::Stats(_) | WireFrame::StatsError(_) => {
                panic!("the fixture holds no marketStatsV2 frame")
            }
            WireFrame::BadBook(_) => panic!("a captured image did not read: {text}"),
        }
    }
    assert_eq!((books, trades, acked), (9, 12, 9));
}

/// Every captured level reads as the `f64` its number text is, the value
/// any JSON reader gives it.
#[test]
fn captured_levels_read_as_their_text() {
    for text in frames().filter(|text| text.starts_with(r#"{"channel":"l2Book""#)) {
        let json: JsonValue = serde_json::from_str(text).unwrap();
        let symbol = json["coin"].as_str().unwrap();
        let NormalizedBook::Valid { bids, asks } = book(text, symbol).unwrap() else {
            panic!()
        };
        for (side, levels) in [("bids", bids), ("asks", asks)] {
            let expected: Vec<Level> = json[side]
                .as_array()
                .unwrap()
                .iter()
                .map(|level| Level {
                    price: level[0].as_f64().unwrap(),
                    size: level[1].as_f64().unwrap(),
                })
                .collect();
            assert_eq!(levels, expected, "{symbol} {side}");
        }
    }
}

/// kBONK's base lot is 100 kBONK (`baseLotsDecimals` -2) and its tick
/// 0.000001 USDC.
#[test]
fn negative_lot_decimals_read_from_a_live_kbonk_image_and_trade() {
    assert_eq!(units("kBONK").base_lots_decimals, -2);
    let image = frames()
        .find(|text| text.starts_with(r#"{"channel":"l2Book","coin":"kBONK""#))
        .unwrap();
    let NormalizedBook::Valid { bids, .. } = book(image, "kBONK").unwrap() else {
        panic!()
    };
    assert_eq!(
        bids[0],
        Level {
            price: 0.001918,
            size: 105_000.0
        }
    );
    let text = frames()
        .find(|text| text.starts_with(r#"{"channel":"trades","symbol":"kBONK""#))
        .unwrap();
    let trade = trades_of(text, "kBONK").remove(0);
    // 24 lots of 100 for 4,610,400 quote lots (4.6104 USDC).
    assert_eq!(trade.size, 2_400.0);
    assert_eq!(trade.price, 0.001921);
    assert_eq!(trade.side, Side::Buy);
    assert_eq!(trade.sequence, 144_980);

    // A size that is not whole hundreds is off the lot grid.
    let off_lot = book_frame("kBONK", 1, 1, "[[0.001918,150.0]]", "[]");
    assert!(book(&off_lot, "kBONK").is_err());
    let on_lot = book_frame("kBONK", 1, 1, "[[0.001918,1e3]]", "[[1.919e-3,200]]");
    assert!(matches!(
        book(&on_lot, "kBONK").unwrap(),
        NormalizedBook::Valid { bids, asks } if bids[0].size == 1_000.0 && asks[0].price == 0.001919
    ));
}

#[test]
fn trades_keep_their_lots_side_and_builder_fee() {
    let text = frames()
        .find(|text| text.contains(r#""tradeSequenceNumber":"2530820""#))
        .unwrap();
    let trade = trades_of(text, "SOL").remove(0);
    // 169 lots of 0.01 SOL for 94.0992 USDC over two fills.
    assert_eq!(trade.size, 1.69);
    assert_eq!(trade.price, 55.68);
    assert_eq!(trade.side, Side::Buy);
    assert_eq!(trade.key, (482_872_784, 134));
    assert_eq!(trade.timestamp_ns, 1_797_568_336_000_000_000);
    assert_eq!(trade.extra.num_fills, 2);
    assert_eq!(trade.extra.base_lots, 169);
    assert_eq!(trade.extra.quote_lots, 94_099_200);
    assert_eq!(trade.extra.fee_in_quote_lots, 32_935);
    let fee = trade.extra.builder_fee.unwrap();
    assert_eq!(
        fee.authority,
        "GNBN6VZCWBSy8EWFUt2b5mTF1stwPAwhcTFtYRBr8xkT"
    );
    assert_eq!(fee.fee_in_quote_lots, 94_132);
    assert_eq!(fee.trade_event_index, Some(10));

    let sell = trades_of(&trade_frame("BTC", 5, 9, "ask", (100, 447_350_000)), "BTC").remove(0);
    assert_eq!(sell.side, Side::Sell);
    assert_eq!((sell.price, sell.size), (44_735.0, 0.01));
    assert_eq!(sell.extra.builder_fee, None);
    // A VWAP between ticks is kept: trade prices are not checked against
    // the grid.
    let between = trade_frame("BTC", 6, 9, "bid", (250, 1_114_755_000));
    assert_eq!(trades_of(&between, "BTC")[0].price, 44_590.2);
    for bad in [
        trade_frame("BTC", 7, 9, "buy", (1, 1)),
        trade_frame("BTC", 7, 9, "bid", (0, 1)),
        trade_frame("BTC", 7, 9, "bid", (1, 0)),
    ] {
        let WireFrame::Trades(wire) = parse_frame(&bad).unwrap() else {
            panic!()
        };
        assert!(
            normalize_trade(&wire.trades[0], units("BTC")).is_err(),
            "{bad}"
        );
    }
}

/// Every level must be a positive whole number of ticks and lots, and each
/// side strictly ordered; anything else is an error, not a dropped level.
#[test]
fn book_levels_off_the_grid_or_out_of_order_are_errors() {
    let sol = |bids: &str, asks: &str| book(&book_frame("SOL", 1, 1, bids, asks), "SOL");
    assert!(sol("[[55.71,19.0]]", "[[55.73,1]]").is_ok());
    for (bids, asks) in [
        ("[[55.715,19.0]]", "[]"),
        ("[[55.71,19.001]]", "[]"),
        ("[[55.71,0.0]]", "[]"),
        ("[[0,1.0]]", "[]"),
        ("[[-55.71,1.0]]", "[]"),
        ("[[55.71,-1.0]]", "[]"),
        ("[[55.7,1.0],[55.71,1.0]]", "[]"),
        ("[[55.7,1.0],[55.7,1.0]]", "[]"),
        ("[]", "[[55.8,1.0],[55.79,1.0]]"),
        ("[[\"55.71\",\"19.0\"]]", "[]"),
        ("[[55.71,19.0,1]]", "[]"),
        ("[[55.71]]", "[]"),
    ] {
        assert!(sol(bids, asks).is_err(), "{bids} {asks}");
    }
    // ORCA: 10 quote lots per 0.1 ORCA lot is a 0.0001 USDC tick.
    let orca = |price: &str| {
        let bids = format!("[[{price},1.0]]");
        book(&book_frame("ORCA", 1, 1, &bids, "[]"), "ORCA")
    };
    assert!(orca("0.9612").is_ok());
    assert!(orca("9.612e-1").is_ok());
    assert!(orca("0.96125").is_err());
    // A level that is not a [price, size] pair still names its market and
    // slot, so only that market's book is replaced.
    let text = book_frame("SOL", 7, 3, "[[55.71,19.0,1]]", "[]");
    let WireFrame::BadBook(bad) = parse_frame(&text).unwrap() else {
        panic!("a bad book")
    };
    assert_eq!(
        (&*bad.coin, bad.slot.0, bad.slot_index.map(|index| index.0)),
        ("SOL", 7, Some(3))
    );
    // Without its slot, a frame cannot be placed, and is an error.
    assert!(parse_frame(r#"{"channel":"l2Book","coin":"SOL","bids":[[1]],"asks":[]}"#).is_err());
}

#[test]
fn a_crossed_image_is_flagged_and_a_locked_one_kept() {
    let sol = |bids: &str, asks: &str| book(&book_frame("SOL", 1, 1, bids, asks), "SOL");
    assert_eq!(
        sol("[[55.72,1.0]]", "[[55.71,2.0]]").unwrap(),
        NormalizedBook::Crossed {
            best_bid: 55.72,
            best_ask: 55.71
        }
    );
    assert!(matches!(
        sol("[[55.71,1.0]]", "[[55.71,2.0]]").unwrap(),
        NormalizedBook::Valid { .. }
    ));
    assert!(matches!(
        sol("[]", "[]").unwrap(),
        NormalizedBook::Valid { bids, asks } if bids.is_empty() && asks.is_empty()
    ));
}

#[test]
fn integers_may_be_numbers_or_strings() {
    let quoted = r#"{"channel":"l2Book","coin":"SOL","timestamp":"1797567964","slot":"482871074","slotIndex":"280","bids":[],"asks":[]}"#;
    let WireFrame::Book(wire) = parse_frame(quoted).unwrap() else {
        panic!()
    };
    assert_eq!(
        (wire.slot.0, wire.slot_index.map(|index| index.0)),
        (482_871_074, Some(280))
    );
    for bad in [
        r#"{"channel":"l2Book","coin":"SOL","timestamp":1.5,"slot":1,"slotIndex":1,"bids":[],"asks":[]}"#,
        r#"{"channel":"l2Book","coin":"SOL","timestamp":-1,"slot":1,"slotIndex":1,"bids":[],"asks":[]}"#,
        r#"{"channel":"l2Book","coin":"SOL","timestamp":"+1","slot":1,"slotIndex":1,"bids":[],"asks":[]}"#,
        r#"{"channel":"l2Book","coin":"SOL","timestamp":1,"slotIndex":1,"bids":[],"asks":[]}"#,
    ] {
        assert!(parse_frame(bad).is_err(), "{bad}");
    }
}

/// Keys in another order or with spaces miss the fast path but still route;
/// an error frame, an unknown channel and a frame without one are errors.
#[test]
fn frames_route_on_their_channel_and_refuse_the_rest() {
    let reordered = r#"{ "coin": "SOL", "channel": "l2Book", "timestamp": 1, "slot": 1, "slotIndex": 1, "bids": [], "asks": [] }"#;
    assert!(matches!(
        parse_frame(reordered).unwrap(),
        WireFrame::Book(_)
    ));
    // Subscribed for funding: routed whole, read by the funding stream.
    assert!(matches!(
        parse_frame(r#"{"channel":"marketStatsV2"}"#).unwrap(),
        WireFrame::Stats(_)
    ));
    let error = r#"{"channel":"error","error":"unknown symbol","code":400}"#;
    let message = parse_frame(error).err().unwrap().to_string();
    assert!(message.contains("websocket error"), "{message}");
    for text in [
        r#"{"channel":"orderbook","symbol":"SOL","orderbook":{"bids":[],"asks":[]}}"#,
        r#"{"type":"pong"}"#,
        r#"[]"#,
        "not json",
        r#"{"channel":"l2Book","coin":"SOL"}"#,
    ] {
        assert!(parse_frame(text).is_err(), "{text}");
    }
}

// ---------------------------------------------------------------------------
// Schema and archive rows
// ---------------------------------------------------------------------------

fn strip_docs(value: &mut JsonValue) {
    match value {
        JsonValue::Object(map) => {
            map.remove("doc");
            map.values_mut().for_each(strip_docs);
        }
        JsonValue::Array(items) => items.iter_mut().for_each(strip_docs),
        _ => {}
    }
}

/// The payload union is the shared level-events one, in the order replay
/// reads it by, with Phoenix's trade fields after `tradeId`.
#[test]
fn the_schema_shares_the_level_events_union() {
    let parse = |text: &str| {
        let mut schema: JsonValue = serde_json::from_str(text).unwrap();
        strip_docs(&mut schema);
        schema
    };
    let ours = parse(SCHEMA);
    let shared = parse(include_str!("../../schemas/pendle_lob_event.avsc"));
    let field = |schema: &JsonValue, name: &str| {
        schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["name"] == name)
            .unwrap()
            .clone()
    };
    let (ours_payload, shared_payload) = (
        field(&ours, "payload")["type"].clone(),
        field(&shared, "payload")["type"].clone(),
    );
    assert_eq!(ours_payload.as_array().unwrap().len(), 3);
    assert_eq!(ours_payload[0], shared_payload[0], "Snapshot branch");
    assert_eq!(ours_payload[1], shared_payload[1], "L2Update branch");
    assert_eq!(
        ours_payload[2]["fields"].as_array().unwrap()[..4],
        shared_payload[2]["fields"].as_array().unwrap()[..4],
        "the Trade branch's shared fields"
    );
    for name in [
        "eventType",
        "sequenceNumber",
        "timestampNs",
        "receivedTimestampNs",
        "symbol",
    ] {
        assert_eq!(field(&ours, name), field(&shared, name), "{name}");
    }
}

pub(super) fn record_field<'a>(record: &'a Value, name: &str) -> &'a Value {
    let Value::Record(fields) = record else {
        panic!("not a record: {record:?}")
    };
    &fields.iter().find(|(field, _)| field == name).unwrap().1
}

/// Rows written with the schema read back with every field.
#[test]
fn rows_round_trip_through_avro() {
    let schema = Schema::parse_str(SCHEMA).unwrap();
    let text = frames()
        .find(|text| text.contains(r#""tradeSequenceNumber":"2530820""#))
        .unwrap();
    let trade = trades_of(text, "SOL").remove(0);
    let snapshot = || LevelPayload::Snapshot {
        bids: vec![Level {
            price: 55.71,
            size: 19.0,
        }],
        asks: Vec::new(),
    };
    let rows: Vec<(PhoenixPayload, (u64, Option<u32>))> = vec![
        (snapshot(), (482_871_074, Some(280))),
        (
            LevelPayload::Trade {
                side: trade.side,
                price: trade.price,
                size: trade.size,
                trade_id: trade.sequence.to_string(),
                extra: trade.extra.clone(),
            },
            (trade.key.0, Some(trade.key.1)),
        ),
        // An image Phoenix sent without a slotIndex.
        (snapshot(), (482_871_075, None)),
    ];
    let mut writer = Writer::new(&schema, Vec::new());
    for (index, (payload, key)) in rows.into_iter().enumerate() {
        writer
            .append(encode_avro_event(
                index as i64,
                1_797_568_336_000_000_000,
                1_797_568_337_175_841_523,
                "SOLUSDCP".to_owned(),
                key,
                payload,
            ))
            .unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let read: Vec<Value> = Reader::new(&bytes[..])
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(read.len(), 3);
    assert_eq!(record_field(&read[0], "slot"), &Value::Long(482_871_074));
    let index = |index| Value::Union(1, Box::new(Value::Int(index)));
    assert_eq!(record_field(&read[0], "slotIndex"), &index(280));
    assert_eq!(record_field(&read[1], "slotIndex"), &index(134));
    assert_eq!(
        record_field(&read[2], "slotIndex"),
        &Value::Union(0, Box::new(Value::Null))
    );
    assert_eq!(
        record_field(&read[0], "eventType"),
        &Value::Enum(1, "Snapshot".to_owned())
    );
    assert_eq!(
        record_field(&read[1], "timestampNs"),
        &Value::Long(1_797_568_336_000_000_000)
    );
    let Value::Union(2, trade_row) = record_field(&read[1], "payload") else {
        panic!("trade branch")
    };
    let some = |value| Value::Union(1, Box::new(value));
    for (name, value) in [
        ("side", Value::Enum(1, "Buy".to_owned())),
        ("price", Value::Double(55.68)),
        ("size", Value::Double(1.69)),
        ("tradeId", Value::String("2530820".to_owned())),
        ("tradeSequenceNumber", Value::Long(2_530_820)),
        ("numFills", Value::Int(2)),
        ("baseLots", Value::Long(169)),
        ("quoteLots", Value::Long(94_099_200)),
        ("feeInQuoteLots", Value::Long(32_935)),
        (
            "builderAuthority",
            some(Value::String(
                "GNBN6VZCWBSy8EWFUt2b5mTF1stwPAwhcTFtYRBr8xkT".to_owned(),
            )),
        ),
        ("builderFeeInQuoteLots", some(Value::Long(94_132))),
        ("builderTradeEventIndex", some(Value::Int(10))),
    ] {
        assert_eq!(record_field(trade_row, name), &value, "{name}");
    }
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[test]
fn crypto_equity_and_commodity_markets_are_recorded() {
    let recorded: Vec<_> = [
        "SOL", "BTC", "ETH", "ORCA", "kBONK", "SPCX", "GOOGL", "AAPL", "GOLD",
    ]
    .into_iter()
    .map(definition)
    .collect();
    refuse_unrecorded_asset_classes(&recorded).unwrap();
    let mut definitions = recorded.clone();
    definitions.push(definition("EURUSD"));
    let error = refuse_unrecorded_asset_classes(&definitions)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("EURUSD (no asset class)")
            && error.contains("crypto, equities, commodities"),
        "{error}"
    );
    assert!(
        !error.contains("GOLD") && !error.contains("SPCX"),
        "{error}"
    );
    let mut other = definition("GOLD");
    other.asset_class = Some("fx".to_owned());
    let error = refuse_unrecorded_asset_classes(&[other])
        .unwrap_err()
        .to_string();
    assert!(error.contains("GOLD (fx)"), "{error}");
}

#[test]
fn a_recorded_market_is_its_symbol_alone() {
    let entry: RecordedMarket = serde_json::from_value(json!({"symbol": "kBONK"})).unwrap();
    assert_eq!(entry.symbol, "kBONK");
    let extra = json!({"symbol": "SOL", "coin": "SOL"});
    assert!(serde_json::from_value::<RecordedMarket>(extra).is_err());
}

// ---------------------------------------------------------------------------
// The recorder against a local Phoenix
// ---------------------------------------------------------------------------

/// What the local socket does once every subscribe has arrived.
pub(super) enum Step {
    Send(String),
    /// Send these frames in one write, so one socket read takes them all.
    Batch(Vec<String>),
    Ping,
    Wait(Duration),
    /// Wait up to this long for the recorder's next text frame, and add it
    /// to the log if one comes.
    Receive(ClientLog, Duration),
    /// Run this, between two frames.
    Do(Box<dyn FnOnce() + Send>),
    /// For up to `within`, send `frames(n)` for n = 0, 1, ... every
    /// `every`, log every text frame the recorder sends, and answer each
    /// `marketStatsV2` subscribe or unsubscribe as Phoenix does (an ack
    /// echoing it, `subscribed` or `unsubscribed`); end after the first
    /// one if `until_asked`.
    Serve {
        log: ClientLog,
        within: Duration,
        every: Duration,
        frames: Box<dyn FnMut(u64) -> Vec<String> + Send>,
        until_asked: bool,
    },
}

/// Phoenix's ack of a `marketStatsV2` subscribe or unsubscribe, if
/// `request` is one.
fn stats_answer(request: &JsonValue) -> Option<String> {
    let status = match request["type"].as_str()? {
        "subscribe" => "subscribed",
        "unsubscribe" => "unsubscribed",
        _ => return None,
    };
    (request["subscription"]["channel"] == "marketStatsV2").then(|| {
        json!({
            "channel": "subscriptionStatus",
            "status": status,
            "subscription": request["subscription"],
            "clientId": "test",
        })
        .to_string()
    })
}

/// The text frames the recorder sent after its first subscribes.
pub(super) type ClientLog = std::sync::Arc<std::sync::Mutex<Vec<JsonValue>>>;

/// A local Phoenix websocket for one connection: it checks the `l2Book` and
/// `trades` subscribe of each of `markets` and the one `marketStatsV2`
/// subscribe, plays `steps`, then sends a Close frame if `close` or holds the
/// socket open and silent.
pub(super) async fn phoenix_socket(markets: &[&str], steps: Vec<Step>, close: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let mut expected: Vec<JsonValue> = markets
        .iter()
        .flat_map(|symbol| {
            [
                json!({"type":"subscribe","subscription":{"channel":"l2Book","coin":symbol}}),
                json!({"type":"subscribe","subscription":{"channel":"trades","symbol":symbol}}),
            ]
        })
        .collect();
    expected.push(
        json!({"type":"subscribe","subscription":{"channel":"marketStatsV2","symbols":markets}}),
    );
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut received = Vec::new();
        while received.len() < expected.len() {
            let message = socket.next().await.unwrap().unwrap();
            received.push(serde_json::from_str::<JsonValue>(message.to_text().unwrap()).unwrap());
        }
        assert_eq!(received, expected, "subscribes");
        for step in steps {
            let sent = match step {
                Step::Send(text) => socket.send(Message::Text(text.into())).await,
                Step::Batch(texts) => {
                    for text in texts {
                        if socket.feed(Message::Text(text.into())).await.is_err() {
                            return;
                        }
                    }
                    socket.flush().await
                }
                Step::Ping => socket.send(Message::Ping(Vec::new().into())).await,
                Step::Wait(duration) => {
                    tokio::time::sleep(duration).await;
                    Ok(())
                }
                Step::Receive(log, within) => {
                    let deadline = tokio::time::Instant::now() + within;
                    while let Ok(Some(Ok(message))) =
                        tokio::time::timeout_at(deadline, socket.next()).await
                    {
                        if let Message::Text(text) = message {
                            log.lock()
                                .unwrap()
                                .push(serde_json::from_str(text.as_str()).unwrap());
                            break;
                        }
                    }
                    Ok(())
                }
                Step::Do(action) => {
                    action();
                    Ok(())
                }
                Step::Serve {
                    log,
                    within,
                    every,
                    mut frames,
                    until_asked,
                } => {
                    let deadline = tokio::time::Instant::now() + within;
                    let mut asked = false;
                    let mut n = 0;
                    while !asked && tokio::time::Instant::now() < deadline {
                        for text in frames(n) {
                            if socket.send(Message::Text(text.into())).await.is_err() {
                                return;
                            }
                        }
                        n += 1;
                        let pause = (tokio::time::Instant::now() + every).min(deadline);
                        while let Ok(Some(Ok(message))) =
                            tokio::time::timeout_at(pause, socket.next()).await
                        {
                            let Message::Text(text) = message else {
                                continue;
                            };
                            let request: JsonValue = serde_json::from_str(text.as_str()).unwrap();
                            let answer = stats_answer(&request);
                            log.lock().unwrap().push(request);
                            if let Some(answer) = answer
                                && socket.send(Message::Text(answer.into())).await.is_err()
                            {
                                return;
                            }
                            if until_asked {
                                asked = true;
                                break;
                            }
                        }
                    }
                    Ok(())
                }
            };
            if sent.is_err() {
                return;
            }
        }
        if close {
            let _ = socket.send(Message::Close(None)).await;
        }
        while socket.next().await.is_some() {}
    });
    url
}

pub(super) fn sends(frames: Vec<String>) -> Vec<Step> {
    frames.into_iter().map(Step::Send).collect()
}

fn recorded(symbols: &[&str]) -> Vec<JsonValue> {
    symbols
        .iter()
        .map(|symbol| json!({ "symbol": symbol }))
        .collect()
}

/// Run the recorder against `ws_url`, with the captured REST market list,
/// and hand its error to `check`. Every other REST path is a 404, so the
/// funding anchor fails throughout.
pub(super) fn run_phoenix(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    symbols: &[&str],
    ws_url: &str,
    vars: &[(&str, Option<&str>)],
    check: impl FnOnce(&Path, anyhow::Error),
) {
    run_phoenix_with_views(runtime, name, symbols, ws_url, vars, Vec::new(), check);
}

/// [`run_phoenix`], with `views` answering `/v1/view/exchange/market/{symbol}`.
pub(super) fn run_phoenix_with_views(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    symbols: &[&str],
    ws_url: &str,
    vars: &[(&str, Option<&str>)],
    views: Vec<(String, JsonValue)>,
    check: impl FnOnce(&Path, anyhow::Error),
) {
    let markets: JsonValue = serde_json::from_str(MARKETS).unwrap();
    run_phoenix_with_markets(runtime, name, symbols, ws_url, vars, markets, views, check);
}

/// [`run_phoenix_with_views`], with `markets` as the REST market list.
#[allow(clippy::too_many_arguments)]
fn run_phoenix_with_markets(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    symbols: &[&str],
    ws_url: &str,
    vars: &[(&str, Option<&str>)],
    markets: JsonValue,
    views: Vec<(String, JsonValue)>,
    check: impl FnOnce(&Path, anyhow::Error),
) {
    let api = runtime.block_on(serve_json(move |target, _| {
        if target == "/v1/view/exchange/markets" {
            return (200, markets.clone());
        }
        match views.iter().find(|(path, _)| path == target) {
            Some((_, view)) => (200, view.clone()),
            None => (404, json!({"error": "not found"})),
        }
    }));
    run_phoenix_with_api(runtime, name, symbols, ws_url, vars, &api, |_| {}, check);
}

/// [`run_phoenix`] against the REST API at `api`, with `prepare` given the
/// test's root before the recorder starts.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_phoenix_with_api(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    symbols: &[&str],
    ws_url: &str,
    vars: &[(&str, Option<&str>)],
    api: &str,
    prepare: impl FnOnce(&Path),
    check: impl FnOnce(&Path, anyhow::Error),
) {
    let mut all = vec![
        ("PHOENIX_API_URL", Some(api)),
        ("PHOENIX_WS_URL", Some(ws_url)),
        // A test that sets a limit passes it in `vars`, after these.
        ("PHOENIX_BOOK_MAX_AGE_SECONDS", None),
        ("PHOENIX_BOOK_AFTER_TRADE_SECONDS", None),
        ("PHOENIX_EVENTS_FLUSH_SECONDS", None),
        ("PHOENIX_STATS_SILENCE_SECONDS", None),
        ("PHOENIX_ANCHOR_REQUEST_GAP_MS", None),
    ];
    all.extend_from_slice(vars);
    let default_segments = !vars.iter().any(|(name, _)| *name == "SEGMENT_SECONDS");
    with_recorder_env(name, &recorded(symbols), &all, |root| {
        // The wait first: what `prepare` sets up may run on the clock.
        let segment = default_segments.then(clear_of_a_rotation);
        prepare(root);
        let error = run_until_done(runtime, run_from_env).expect_err("the recorder must fail");
        if let Some(segment) = segment {
            assert_eq!(
                segment_of(now_timestamp_ns().unwrap()),
                segment,
                "the run crossed a segment boundary"
            );
        }
        check(root, error);
    });
}

/// The recorder's default segment length, in nanoseconds.
const DEFAULT_SEGMENT_NS: i64 = 900 * 1_000_000_000;

fn segment_of(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(DEFAULT_SEGMENT_NS)
}

/// Wait, if need be, until a run on the default 15-minute segments cannot
/// cross a segment boundary of the wall clock, and return the segment it
/// runs in. A rotation writes a second file and a seed continuing the
/// chain, which a test counting rows, kinds or files would read as a
/// failure. A run lasts at most [`run_until_done`]'s 20 s.
fn clear_of_a_rotation() -> i64 {
    let room_ns = 25 * 1_000_000_000;
    let now = now_timestamp_ns().unwrap();
    let left_ns = DEFAULT_SEGMENT_NS - now.rem_euclid(DEFAULT_SEGMENT_NS);
    if left_ns < room_ns {
        std::thread::sleep(std::time::Duration::from_nanos(
            u64::try_from(left_ns).unwrap() + 100_000_000,
        ));
    }
    segment_of(now_timestamp_ns().unwrap())
}

pub(super) fn rows(path: &Path) -> Vec<Value> {
    Reader::new(std::fs::File::open(path).unwrap())
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

pub(super) fn market_segments(root: &Path, market_dir: &str) -> Vec<PathBuf> {
    segment_files(&root.join("market_data/phoenix/events").join(market_dir))
}

/// Every events row of a market, segment after segment. A run can cross a
/// segment boundary of the wall clock, so a test that counts rows reads
/// them all rather than the first segment's.
pub(super) fn market_rows(root: &Path, market_dir: &str) -> Vec<Value> {
    market_segments(root, market_dir)
        .iter()
        .flat_map(|path| rows(path))
        .collect()
}

/// A finalized segment's `<start>_<end>.avro`.
fn window(path: &Path) -> (i64, i64) {
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let (start, end) = stem.split_once('_').expect("a finalized segment name");
    (start.parse().unwrap(), end.parse().unwrap())
}

pub(super) fn publisher_sequences(payloads: &[Vec<u8>], instrument: &str) -> Vec<u64> {
    payloads
        .iter()
        .filter_map(|payload| serde_json::from_slice::<JsonValue>(payload).ok())
        .filter(|envelope| {
            envelope["instrument"]
                .as_str()
                .is_some_and(|name| name.ends_with(instrument))
        })
        .map(|envelope| envelope["publisher_sequence"].as_u64().unwrap())
        .collect()
}

/// Books and trades on two markets are archived with their definition,
/// slot keys and lots. A stale image is dropped before it takes a publisher
/// sequence, a crossed one becomes an empty book, and every sequence taken
/// is published. The socket's Close ends the recorder with an error and
/// finalizes both segments.
#[test]
fn books_and_trades_are_archived_and_published() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sol_book = |slot, index, bids: &str, asks: &str| book_frame("SOL", slot, index, bids, asks);
    let mut steps = sends(acks(&["SOL", "kBONK"]));
    // Let the recorder's NATS connection settle.
    steps.push(Step::Wait(Duration::from_millis(200)));
    // A pause after each frame, so each is a read of its own.
    for frame in [
        sol_book(100, 5, "[[55.71,19.0],[55.7,254.52]]", "[[55.73,1.5]]"),
        trade_frame("SOL", 2_530_820, 100, "bid", (169, 94_099_200)),
        // Behind the last image: dropped.
        sol_book(100, 4, "[[55.6,1.0]]", "[[55.8,1.0]]"),
        // Crossed: an empty book.
        sol_book(101, 0, "[[55.75,1.0]]", "[[55.74,1.0]]"),
        book_frame(
            "kBONK",
            100,
            6,
            "[[0.001918,105000.0]]",
            "[[0.00192,200.0]]",
        ),
    ] {
        steps.push(Step::Send(frame));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    // One read: a trade and an image a venue second apart.
    steps.push(Step::Batch(vec![
        trade_frame("SOL", 2_530_821, 101, "ask", (100, 55_740_000)),
        sol_book(101, 3, "[[55.74,2.0]]", "[[55.75,1.0]]"),
    ]));
    steps.push(Step::Ping);
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "kBONK"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    run_phoenix(
        &runtime,
        "phoenix_archive",
        &["SOL", "kBONK"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let sol = market_segments(root, "SOLUSDCP");
            assert_eq!(sol.len(), 1, "{sol:?}");
            window(&sol[0]);
            assert_eq!(
                segment_definition::<MarketDefinition>(&sol[0]),
                definition("SOL")
            );
            let sol_rows = rows(&sol[0]);
            let kinds: Vec<_> = sol_rows
                .iter()
                .map(|row| match record_field(row, "eventType") {
                    Value::Enum(_, kind) => kind.clone(),
                    other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(
                kinds,
                ["Snapshot", "Trade", "Snapshot", "Trade", "Snapshot"]
            );
            assert_eq!(record_field(&sol_rows[2], "slot"), &Value::Long(101));
            assert_eq!(
                record_field(&sol_rows[2], "slotIndex"),
                &Value::Union(1, Box::new(Value::Int(0)))
            );
            let Value::Union(0, crossed) = record_field(&sol_rows[2], "payload") else {
                panic!("the crossed image's row is a snapshot")
            };
            assert_eq!(record_field(crossed, "bids"), &Value::Array(Vec::new()));
            assert_eq!(record_field(crossed, "asks"), &Value::Array(Vec::new()));
            assert_eq!(
                record_field(&sol_rows[3], "receivedTimestampNs"),
                record_field(&sol_rows[4], "receivedTimestampNs"),
                "one read"
            );
            let sequences: Vec<_> = sol_rows
                .iter()
                .map(|row| record_field(row, "sequenceNumber").clone())
                .collect();
            // The events of one read share one envelope, whatever their
            // venue seconds.
            assert_eq!(sequences, [0, 1, 2, 3, 3].map(Value::Long));
            let kbonk = market_segments(root, "KBONKUSDCP");
            assert_eq!(kbonk.len(), 1);
            assert_eq!(rows(&kbonk[0]).len(), 1);

            std::thread::sleep(Duration::from_millis(300));
            let payloads = payloads.lock().unwrap();
            assert_eq!(
                publisher_sequences(&payloads, "SOLUSDCP"),
                [0, 1, 2, 3],
                "every sequence taken is published"
            );
            assert_eq!(publisher_sequences(&payloads, "KBONKUSDCP"), [0]);
        },
    );
}

/// An image with a bad level becomes an empty book for its market alone:
/// the next image seeds it again, and the other market records on. A trade
/// that cannot be read still ends the recorder, since it is never resent.
#[test]
fn a_bad_level_unseeds_only_its_market_and_a_bad_trade_still_stops() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL", "kBONK"]));
    for frame in [
        book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[[55.72,1.0]]"),
        // Off the grid, then not a pair.
        book_frame("SOL", 2, 0, "[[55.715,1.0]]", "[[55.72,1.0]]"),
        book_frame("SOL", 3, 0, "[[55.71]]", "[[55.72,1.0]]"),
        book_frame(
            "kBONK",
            100,
            6,
            "[[0.001918,105000.0]]",
            "[[0.00192,200.0]]",
        ),
        book_frame("SOL", 4, 0, "[[55.71,2.0]]", "[[55.72,1.0]]"),
        // No lots: never dropped, so the recorder stops.
        trade_frame("SOL", 10, 5, "bid", (0, 557_100)),
    ] {
        steps.push(Step::Send(frame));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "kBONK"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_bad_level",
        &["SOL", "kBONK"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("filled 0 base lots"),
                "{error:#}"
            );
            let sol = market_rows(root, "SOLUSDCP");
            let sizes: Vec<(usize, usize)> = sol
                .iter()
                .map(|row| {
                    let Value::Union(0, snapshot) = record_field(row, "payload") else {
                        panic!("a snapshot")
                    };
                    let count = |side| match record_field(snapshot, side) {
                        Value::Array(levels) => levels.len(),
                        other => panic!("{other:?}"),
                    };
                    (count("bids"), count("asks"))
                })
                .collect();
            assert_eq!(sizes, [(1, 1), (0, 0), (0, 0), (1, 1)]);
            assert_eq!(record_field(&sol[2], "slot"), &Value::Long(3));
            assert_eq!(market_rows(root, "KBONKUSDCP").len(), 1);
        },
    );
}

/// Flushing and closing reach every market even after one fails, and give
/// the first failure.
#[test]
fn every_market_is_flushed_after_one_fails() {
    let mut markets = [1, 2, 3, 4];
    let mut seen = Vec::new();
    let result = super::on_every(&mut markets, |market| {
        seen.push(*market);
        *market *= 10;
        if *market % 20 == 0 {
            anyhow::bail!("market {market} failed");
        }
        Ok(())
    });
    assert_eq!(seen, [1, 2, 3, 4]);
    assert_eq!(markets, [10, 20, 30, 40]);
    assert_eq!(result.unwrap_err().to_string(), "market 20 failed");
    assert!(super::on_every(&mut markets, |_| Ok(())).is_ok());
}

/// A silence past the limit is reported once, counted, and its length
/// given when the market speaks again.
#[test]
fn a_silence_is_warned_about_once() {
    let start = tokio::time::Instant::now();
    let at = |seconds: u64| start + Duration::from_secs(seconds);
    let limit = Duration::from_secs(120);
    let mut watch = super::SilenceWatch::new(start);
    assert!(!watch.went_silent(at(120), limit), "at the limit");
    assert!(watch.went_silent(at(121), limit));
    assert!(!watch.went_silent(at(500), limit), "once per silence");
    assert_eq!(watch.silences, 1);
    assert_eq!(watch.heard(at(600)), Some(Duration::from_secs(600)));
    assert_eq!(watch.heard(at(601)), None, "no silence to end");
    assert!(!watch.went_silent(at(700), limit));
    assert!(watch.went_silent(at(722), limit));
    assert_eq!(watch.silences, 2);
}

/// One market going quiet while another sends is warned about, never
/// fatal: here kBONK sends one image and then nothing for over twice the
/// (test) limit while SOL sends on, and the recorder runs until the socket
/// closes.
#[test]
fn one_quiet_market_does_not_stop_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL", "kBONK"]));
    steps.push(Step::Send(book_frame(
        "kBONK",
        1,
        0,
        "[[0.001918,105000.0]]",
        "[[0.00192,200.0]]",
    )));
    for slot in 2..27 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[[55.72,1.0]]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "kBONK"], steps, true));
    run_phoenix(
        &runtime,
        "phoenix_quiet_market",
        &["SOL", "kBONK"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 25);
            assert_eq!(market_rows(root, "KBONKUSDCP").len(), 1);
        },
    );
}

/// An equity and a commodity market are recorded beside a crypto one, and
/// their going quiet (after hours, a weekend, a holiday) is never fatal:
/// SPCX and GOLD each send one image (levels from the 21 December
/// after-hours capture) and then nothing for over twice the (test) silence
/// limit while SOL sends on, and the recorder runs until the socket closes.
#[test]
fn quiet_equity_and_commodity_markets_do_not_stop_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let markets = ["SOL", "SPCX", "GOLD"];
    let mut steps = sends(acks(&markets));
    steps.push(Step::Send(book_frame(
        "SPCX",
        1,
        0,
        "[[155.97,6.397]]",
        "[[155.98,3.0]]",
    )));
    steps.push(Step::Send(book_frame(
        "GOLD",
        1,
        1,
        "[[3652.1,0.11]]",
        "[[3652.9,0.11]]",
    )));
    for slot in 2..27 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[[55.72,1.0]]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&markets, steps, true));
    run_phoenix(
        &runtime,
        "phoenix_quiet_session_markets",
        &markets,
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(market_rows(root, "SOLUSDCP").len(), 25);
            assert_eq!(market_rows(root, "SPCXUSDCP").len(), 1);
            assert_eq!(market_rows(root, "GOLDUSDCP").len(), 1);
        },
    );
}

/// A trade whose sequence number skips one ends the recorder, finalizing
/// what it archived.
#[test]
fn a_trade_sequence_gap_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.extend(sends(vec![
        trade_frame("SOL", 10, 1, "bid", (1, 557_100)),
        trade_frame("SOL", 12, 2, "bid", (1, 557_100)),
    ]));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_gap",
        &["SOL"],
        &ws_url,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("went from 10 to 12"),
                "{error:#}"
            );
            let sol = market_segments(root, "SOLUSDCP");
            assert_eq!(sol.len(), 1);
            window(&sol[0]);
            // The run's empty book before its first trade, and the trade.
            assert_eq!(rows(&sol[0]).len(), 2);
        },
    );
}

#[test]
fn an_error_frame_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(
        r#"{"channel":"error","error":"rate limited","code":429}"#.to_owned(),
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_error",
        &["SOL"],
        &ws_url,
        &[],
        |_, error| {
            assert!(error.to_string().contains("rate limited"), "{error:#}");
        },
    );
}

#[test]
fn a_channel_nothing_subscribed_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(
        r#"{"channel":"fills","symbol":"SOL","fills":[]}"#.to_owned(),
    ));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_channel",
        &["SOL"],
        &ws_url,
        &[],
        |_, error| {
            assert!(error.to_string().contains("\"fills\""), "{error:#}");
        },
    );
}

/// A subscription never acked ends the recorder, though data flows.
#[test]
fn an_unacked_subscription_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(vec![ack("l2Book", "coin", "SOL")]);
    for slot in 0..60 {
        steps.push(Step::Send(book_frame(
            "SOL",
            slot,
            0,
            "[[55.71,1.0]]",
            "[]",
        )));
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_unacked",
        &["SOL"],
        &ws_url,
        &[],
        |_, error| {
            assert!(
                error
                    .to_string()
                    .contains("trades SOL subscription not acked"),
                "{error:#}"
            );
        },
    );
}

/// Server pings keep the socket alive, but not a feed that sends nothing.
#[test]
fn pings_alone_do_not_keep_the_recorder_alive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(book_frame("SOL", 1, 0, "[[55.71,1.0]]", "[]")));
    for _ in 0..80 {
        steps.push(Step::Ping);
        steps.push(Step::Wait(Duration::from_millis(200)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, false));
    run_phoenix(
        &runtime,
        "phoenix_pings",
        &["SOL"],
        &ws_url,
        &[],
        |_, error| {
            assert!(
                error.to_string().contains("no book or trade for 3s"),
                "{error:#}"
            );
        },
    );
}

/// A market of an unrecorded asset class (FX, none given) or an unlisted
/// market is refused before anything connects.
#[test]
fn a_market_of_an_unrecorded_asset_class_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let unused = "ws://127.0.0.1:9";
    run_phoenix(
        &runtime,
        "phoenix_fx",
        &["SOL", "EURUSD"],
        unused,
        &[],
        |root, error| {
            assert!(
                error.to_string().contains("EURUSD (no asset class)"),
                "{error:#}"
            );
            assert!(segment_files(&root.join("market_data")).is_empty());
        },
    );
    run_phoenix(
        &runtime,
        "phoenix_unlisted",
        &["NOPE"],
        unused,
        &[],
        |_, error| {
            assert!(error.to_string().contains("NOPE"), "{error:#}");
        },
    );
}

/// A requested market Phoenix has paused is left out, and the others are
/// recorded: the socket subscribes SOL alone and SOL's book is archived.
#[test]
fn a_paused_market_is_left_out_and_the_rest_recorded() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut markets: JsonValue = serde_json::from_str(MARKETS).unwrap();
    for market in markets.as_array_mut().unwrap() {
        if market["symbol"] == "ORCA" {
            market["marketStatus"] = json!("paused");
        }
    }
    let mut steps = sends(acks(&["SOL"]));
    steps.push(Step::Send(book_frame(
        "SOL",
        1,
        0,
        "[[55.71,1.0]]",
        "[[55.72,1.0]]",
    )));
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    run_phoenix_with_markets(
        &runtime,
        "phoenix_paused",
        &["ORCA", "SOL"],
        &ws_url,
        &[],
        markets,
        Vec::new(),
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let sol = market_segments(root, "SOLUSDCP");
            assert_eq!(sol.len(), 1);
            assert_eq!(rows(&sol[0]).len(), 1);
            assert!(market_segments(root, "ORCAUSDCP").is_empty());
        },
    );
}

/// With 1 s windows, a run across window ends writes one segment per
/// window, each named for its UTC-aligned window but for the run's first
/// start and last end, with no gap or overlap between them.
#[test]
fn segments_rotate_on_utc_aligned_windows() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps = sends(acks(&["SOL"]));
    for slot in 0..14 {
        let image = book_frame("SOL", slot, 0, "[[55.71,1.0]]", "[[55.72,1.0]]");
        steps.push(Step::Send(image));
        steps.push(Step::Wait(Duration::from_millis(250)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["SOL"], steps, true));
    let vars = [("SEGMENT_SECONDS", Some("1"))];
    run_phoenix(
        &runtime,
        "phoenix_rotation",
        &["SOL"],
        &ws_url,
        &vars,
        |root, _| {
            let segments = market_segments(root, "SOLUSDCP");
            assert!(segments.len() >= 3, "{segments:?}");
            let windows: Vec<_> = segments.iter().map(|path| window(path)).collect();
            for (index, (start, end)) in windows.iter().enumerate() {
                assert!(start < end, "{windows:?}");
                if index > 0 {
                    assert_eq!(start % 1_000_000_000, 0, "{windows:?}");
                    assert_eq!(*start, windows[index - 1].1, "{windows:?}");
                }
                if index + 1 < windows.len() {
                    assert_eq!(end % 1_000_000_000, 0, "{windows:?}");
                }
                let definition: MarketDefinition = segment_definition(&segments[index]);
                assert_eq!(definition.venue_symbol, "SOL");
            }
            let total: usize = segments.iter().map(|path| rows(path).len()).sum();
            assert_eq!(total, 14);
        },
    );
}

// ---------------------------------------------------------------------------
// The live stream against replay
// ---------------------------------------------------------------------------

/// The packet a live consumer reads from the envelope the recorder
/// publishes for `payloads`, received in one socket read.
fn live_packet(symbol: &str, payloads: &[PhoenixPayload]) -> MarketDataPacket {
    let updates: Vec<_> = payloads
        .iter()
        .flat_map(|payload| payload.live_updates(ArchivedTradeSide::Aggressor))
        .collect();
    let mut meta = LiveEnvelopeMeta::new(
        VENUE,
        symbol,
        0,
        "phoenix-test",
        1_797_568_336_000_000_000,
        1_797_568_336_712_000_000,
    );
    meta.market_type = Some("perp".to_owned());
    let payload = encode_envelope_payload(&meta, &updates, 1_797_568_336_713_000_000).unwrap();
    parse_market_data_envelope(&payload)
        .unwrap()
        .unwrap()
        .packet
        .unwrap()
}

/// The shortest text of `value` needs more significant digits than one
/// exact step of the fast JSON number reader takes (a significand under
/// 2^53).
fn needs_exact_parse(value: f64) -> bool {
    let text = format!("{value:e}");
    let mantissa = text.split('e').next().unwrap();
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    digits.parse::<u64>().unwrap() >= 1 << 53
}

/// A live consumer reads every price and size the recorder publishes as
/// the very `f64` the archive holds, so replay and the live stream agree to
/// the bit: every level and trade captured, and SOL trades priced from
/// their lots, whose prices (a fill's quote lots over its base lots) can
/// need all 17 significant digits. `55.700185714285716` (3,899,013 quote
/// lots over 7 base lots) is one that rounding its 17-digit significand
/// before scaling would take one ULP low.
#[test]
fn live_envelopes_carry_the_archived_floats_exactly() {
    let mut payloads: Vec<(String, PhoenixPayload)> = Vec::new();
    for text in frames() {
        match parse_frame(text).unwrap() {
            WireFrame::Book(wire) => {
                let NormalizedBook::Valid { bids, asks } =
                    normalize_book(&wire, units(&wire.coin)).unwrap()
                else {
                    panic!("captured image crossed")
                };
                let symbol = definition(&wire.coin).symbol().to_owned();
                payloads.push((symbol, LevelPayload::Snapshot { bids, asks }));
            }
            WireFrame::Trades(wire) => {
                for trade in trades_of(text, &wire.symbol) {
                    let symbol = definition(&wire.symbol).symbol().to_owned();
                    payloads.push((symbol, trade_payload(trade)));
                }
            }
            WireFrame::Ack(_) => {}
            WireFrame::Stats(_) | WireFrame::StatsError(_) => {
                panic!("the fixture holds no marketStatsV2 frame")
            }
            WireFrame::BadBook(_) => panic!("a captured image did not read: {text}"),
        }
    }
    let mut long_prices = 0;
    for base_lots in 1..=200 {
        for quote_lots in (557_000 * base_lots..).take(20) {
            let text = trade_frame("SOL", 1, 1, "bid", (base_lots, quote_lots));
            let trade = trades_of(&text, "SOL").remove(0);
            long_prices += usize::from(needs_exact_parse(trade.price));
            payloads.push(("SOLUSDCP".to_owned(), trade_payload(trade)));
        }
    }
    assert!(long_prices > 1_000, "{long_prices}");
    let pinned = trades_of(&trade_frame("SOL", 1, 1, "bid", (7, 3_899_013)), "SOL").remove(0);
    assert_eq!(pinned.price.to_string(), "55.700185714285716");

    for (symbol, payload) in &payloads {
        let packet = live_packet(symbol, std::slice::from_ref(payload));
        let update = &packet.updates()[0];
        match payload {
            LevelPayload::Snapshot { bids, asks } => {
                let snapshot = update.as_book_snapshot().unwrap();
                for (live, archived) in [(&snapshot.bids, bids), (&snapshot.asks, asks)] {
                    let archived: Vec<_> = archived
                        .iter()
                        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
                        .collect();
                    assert_eq!(live, &archived, "{symbol}");
                }
            }
            LevelPayload::Trade { price, size, .. } => {
                let trade = update.as_trade_update().unwrap();
                assert_eq!(
                    (trade.price.to_bits(), trade.size.to_bits()),
                    (price.to_bits(), size.to_bits()),
                    "{symbol}: live {} x {}, archived {price} x {size}",
                    trade.price,
                    trade.size
                );
            }
            LevelPayload::L2Update { .. } => unreachable!(),
        }
    }
}

fn trade_payload(trade: super::parse::NormalizedTrade) -> PhoenixPayload {
    LevelPayload::Trade {
        side: trade.side,
        price: trade.price,
        size: trade.size,
        trade_id: trade.sequence.to_string(),
        extra: trade.extra,
    }
}

/// The recorder's live packets are the packets replay builds from its
/// segments: one per socket read and market, even when the read holds a
/// trade and an image of different venue seconds; a stale image in
/// neither; a crossed one, or one with a bad level, an empty book in both. Replay notes each
/// update's venue time, which the live stream leaves out for a venue that
/// is not sequence gated; everything else is equal, to the bit. Chunked
/// replay gives the same packets.
#[test]
fn live_packets_are_the_packets_replay_builds() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let sol_book = |slot, index, bids: &str, asks: &str| book_frame("SOL", slot, index, bids, asks);
    let pause = || Step::Wait(Duration::from_millis(100));
    let mut steps = sends(acks(&["SOL", "kBONK"]));
    // Let the recorder's NATS connection settle.
    steps.push(Step::Wait(Duration::from_millis(200)));
    for frame in [
        sol_book(100, 5, "[[55.71,19.0],[55.7,254.52]]", "[[55.73,1.5]]"),
        // Priced 55.700185714285716, past the fast reader's exact step.
        trade_frame("SOL", 2_530_820, 100, "bid", (7, 3_899_013)),
        // Behind the last image: dropped.
        sol_book(100, 4, "[[55.6,1.0]]", "[[55.8,1.0]]"),
        // Crossed: an empty book.
        sol_book(101, 0, "[[55.75,1.0]]", "[[55.74,1.0]]"),
        // Off the tick grid, and a level that is not a pair: empty books.
        sol_book(101, 1, "[[55.745,1.0]]", "[[55.75,1.0]]"),
        sol_book(101, 2, "[[55.74,1.0,9]]", "[[55.75,1.0]]"),
    ] {
        steps.push(Step::Send(frame));
        steps.push(pause());
    }
    // One read: a SOL trade and a SOL image a venue second apart, and a
    // kBONK image.
    steps.push(Step::Batch(vec![
        trade_frame("SOL", 2_530_821, 101, "ask", (100, 55_740_000)),
        sol_book(101, 3, "[[55.74,2.0]]", "[[55.75,1.0]]"),
        book_frame(
            "kBONK",
            100,
            6,
            "[[0.001918,105000.0]]",
            "[[0.00192,200.0]]",
        ),
    ]));
    steps.push(pause());
    let ws_url = runtime.block_on(phoenix_socket(&["SOL", "kBONK"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_live_replay",
        &["SOL", "kBONK"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            std::thread::sleep(Duration::from_millis(300));
            assert_live_is_replay(
                root,
                &payloads,
                (before_ns, after_ns),
                &[("PHOENIX.SOLUSDCP", 6), ("PHOENIX.KBONKUSDCP", 1)],
            );
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let sol = reader
                .load_packets(&InstrumentId::from("PHOENIX.SOLUSDCP"), before_ns, after_ns)
                .unwrap();
            // The crossed image and the two with a bad level.
            for unseed in &sol[2..5] {
                let unseed = unseed.updates()[0].as_book_snapshot().unwrap();
                assert!(unseed.bids.is_empty() && unseed.asks.is_empty());
            }
            // The read's trade and image: one packet, two venue seconds.
            let read = sol[5].updates();
            assert_eq!(read.len(), 2);
            assert!(read[0].as_trade_update().is_some());
            assert!(read[1].as_book_snapshot().is_some());
            assert_ne!(
                read[0].header.venue_timestamp_ns,
                read[1].header.venue_timestamp_ns
            );
            let first_trade = sol[1].updates()[0].as_trade_update().unwrap();
            assert_eq!(first_trade.price.to_string(), "55.700185714285716");
        },
    );
}

/// The recorder's live packets for each of `instruments` are the packets
/// replay builds from its segments, `packets` of them, and chunked replay
/// gives the same. Replay notes each update's venue time, which the live
/// stream leaves out for a venue that is not sequence gated; everything
/// else is equal, to the bit.
pub(super) fn assert_live_is_replay(
    root: &Path,
    payloads: &std::sync::Mutex<Vec<Vec<u8>>>,
    window: (u64, u64),
    instruments: &[(&str, usize)],
) {
    let (before_ns, after_ns) = window;
    let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
    for &(instrument, packets) in instruments {
        let instrument = InstrumentId::from(instrument);
        let live: Vec<MarketDataPacket> = payloads
            .lock()
            .unwrap()
            .iter()
            .filter_map(|payload| parse_market_data_envelope(payload).unwrap())
            .filter(|envelope| envelope.meta.instrument == instrument)
            .filter_map(|envelope| envelope.packet)
            .collect();
        let replayed = reader
            .load_packets(&instrument, before_ns, after_ns)
            .unwrap();
        assert_eq!(replayed.len(), packets, "{instrument}: {replayed:?}");
        let mut venue_seconds = Vec::new();
        let replayed_without_venue_time: Vec<_> = replayed
            .iter()
            .cloned()
            .map(|packet| {
                let mut updates = packet.into_updates();
                for update in &mut updates {
                    match update.header.venue_timestamp_ns.take() {
                        Some(venue) => venue_seconds.push(venue),
                        // Only an empty book the recorder made has none.
                        None => assert!(
                            update
                                .as_book_snapshot()
                                .is_some_and(|book| book.bids.is_empty() && book.asks.is_empty()),
                            "replay notes venue time: {update:?}"
                        ),
                    }
                }
                MarketDataPacket::new(updates)
            })
            .collect();
        assert_eq!(live, replayed_without_venue_time, "{instrument}");
        assert!(
            live.iter()
                .flat_map(MarketDataPacket::updates)
                .all(|update| update.header.venue_timestamp_ns.is_none())
        );
        assert!(venue_seconds.iter().all(|ns| ns % 1_000_000_000 == 0));
        // The shared check: each envelope's venue time is its last
        // row's, and books and signals agree at every packet end.
        crate::test_env::assert_live_replay_equivalence(
            instrument.clone(),
            crate::test_env::captured_envelopes(payloads, instrument.as_str(), packets),
            replayed.clone(),
            &crate::test_env::parity_signals(instrument.as_str()),
        );

        let chunk_ns = (replayed[0].timestamp() - before_ns).max(1);
        let run = HistoricalReplayRun::new(
            reader.clone(),
            vec![instrument.clone()],
            before_ns,
            after_ns,
        )
        .unwrap();
        let mut stream = run.load_continuous_packet_stream(chunk_ns).unwrap();
        let chunked: Vec<_> = stream.by_ref().collect();
        stream.take_error().unwrap();
        assert_eq!(chunked, replayed, "{instrument} chunk invariance");
    }
}

/// The checked-in live recording: SOL and BTC from 07:11:36 to 07:15:00 UTC
/// on 2026-12-18, the first window of a 20-minute read-only run.
const FIXTURE_START_NS: u64 = 1_797_577_896_708_656_133;
const FIXTURE_END_NS: u64 = 1_797_578_100_000_000_000;

pub(super) fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data")
}

/// Replay of the checked-in recording is the same twice, and gives whole,
/// strictly ordered, uncrossed books and every trade at or through the
/// touch on its aggressor's side of the image before it.
#[test]
fn the_checked_in_recording_replays_whole_books_and_aggressor_trades() {
    let reader = HistoricalMarketDataReader::new(Some(fixture_root())).unwrap();
    for (instrument, packets, images, trades) in [
        ("PHOENIX.SOLUSDCP", 237, 233, 4),
        ("PHOENIX.BTCUSDCP", 342, 340, 4),
    ] {
        let instrument = InstrumentId::from(instrument);
        let replayed = reader
            .load_packets(&instrument, FIXTURE_START_NS, FIXTURE_END_NS)
            .unwrap();
        let again = reader
            .load_packets(&instrument, FIXTURE_START_NS, FIXTURE_END_NS)
            .unwrap();
        assert_eq!(replayed, again, "{instrument} replays the same twice");
        assert_eq!(replayed.len(), packets, "{instrument}");
        assert!(
            replayed
                .windows(2)
                .all(|pair| pair[0].timestamp() < pair[1].timestamp())
        );
        let (mut seen_images, mut seen_trades) = (0, 0);
        let mut touch = None;
        for update in replayed.iter().flat_map(MarketDataPacket::updates) {
            let at = update.header.timestamp_ns;
            if let Some(book) = update.as_book_snapshot() {
                seen_images += 1;
                assert!(
                    book.bids
                        .windows(2)
                        .all(|pair| pair[0].price > pair[1].price)
                );
                assert!(
                    book.asks
                        .windows(2)
                        .all(|pair| pair[0].price < pair[1].price)
                );
                assert!(
                    book.bids
                        .iter()
                        .chain(&book.asks)
                        .all(|level| level.price > 0.0 && level.quantity() > 0.0)
                );
                let (bid, ask) = (book.bids[0].price, book.asks[0].price);
                assert!(bid < ask, "{instrument} {bid}/{ask} at {at}");
                touch = Some((bid, ask));
            } else {
                let trade = update.as_trade_update().expect("only images and trades");
                seen_trades += 1;
                assert!(trade.size > 0.0);
                let (bid, ask) = touch.expect("the first trade follows an image");
                match trade.side {
                    Side::Buy => assert!(trade.price >= ask, "{instrument} buy at {at}"),
                    Side::Sell => assert!(trade.price <= bid, "{instrument} sell at {at}"),
                }
            }
        }
        assert_eq!((seen_images, seen_trades), (images, trades), "{instrument}");
    }
}

/// Replay that starts between images begins at the newest image at or
/// before the start, and from there is the whole window's replay.
#[test]
fn replay_from_between_images_starts_at_the_image_before() {
    let reader = HistoricalMarketDataReader::new(Some(fixture_root())).unwrap();
    let instrument = InstrumentId::from("PHOENIX.SOLUSDCP");
    let whole = reader
        .load_packets(&instrument, FIXTURE_START_NS, FIXTURE_END_NS)
        .unwrap();
    for offset_ns in [30_000_000_000, 100_123_456_789, 183_500_000_000] {
        let start = FIXTURE_START_NS + offset_ns;
        let seed = whole
            .iter()
            .rposition(|packet| {
                packet.timestamp() <= start
                    && packet
                        .updates()
                        .iter()
                        .any(|update| update.as_book_snapshot().is_some())
            })
            .unwrap();
        assert!(whole[seed].timestamp() < start, "start between images");
        let replayed = reader
            .load_packets(&instrument, start, FIXTURE_END_NS)
            .unwrap();
        assert_eq!(replayed, whole[seed..], "start {start}");
    }
}

/// Each archived trade's price times size is its quote lots in USDC, and
/// its size is its base lots.
#[test]
fn the_checked_in_trades_reconcile_with_their_lots() {
    for (market_dir, base_lot) in [("SOLUSDCP", 0.01), ("BTCUSDCP", 0.0001)] {
        let mut trades = 0;
        for path in segment_files(&fixture_root().join("phoenix/events").join(market_dir)) {
            for row in rows(&path) {
                let Value::Union(2, trade) = record_field(&row, "payload") else {
                    continue;
                };
                let number = |name| match record_field(trade, name) {
                    Value::Double(value) => *value,
                    Value::Long(value) => *value as f64,
                    other => panic!("{name}: {other:?}"),
                };
                let notional = number("quoteLots") / 1e6;
                let (price, size) = (number("price"), number("size"));
                assert!((price * size - notional).abs() <= notional * 1e-15);
                assert!((size - number("baseLots") * base_lot).abs() <= size * 1e-15);
                trades += 1;
            }
        }
        assert_eq!(trades, 4, "{market_dir}");
    }
}
