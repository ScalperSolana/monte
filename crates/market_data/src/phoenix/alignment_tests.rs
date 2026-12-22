//! Trades against the images around them, on the checked-in ETH recording
//! of 2026-12-19: images that arrive after a trade but are older than it,
//! and prints the images do not explain.
//!
//! The policy these tests pin, live and in replay alike: an image is the
//! venue's whole book as of its `(slot, slotIndex)`, applied in the order it
//! was received; a trade takes its size off the book held when it arrives
//! (see [Adjusting Books for Trades]); an image newer than the last one is
//! taken even when it is older than a trade already applied, and so puts the
//! traded size back until the next image. Nothing re-applies the trade, and
//! no image is dropped for being older than a trade.
//!
//! [Adjusting Books for Trades]: ../../../../docs/concepts/market-data.md

use super::tests::{
    Step, acks, assert_live_is_replay, fixture_root, phoenix_socket, record_field, rows,
    run_phoenix,
};
use crate::live_consume::parse_market_data_envelope;
use crate::recorder_common::now_timestamp_ns;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{capturing_nats, segment_files};
use apache_avro::types::Value;
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataEngine, MarketDataPacket};
use monte_signals::SignalRegistry;
use serde_json::json;
use tokio::time::Duration;

const ETH: &str = "PHOENIX.ETHUSDCP";

/// Receive times of the recording's rows from the image before trade
/// 1565154 to the image after 1565159.
const FIRST_NS: u64 = 1_797_657_148_874_779_873;
const LAST_NS: u64 = 1_797_657_155_676_133_815;

/// A span holding every checked-in Phoenix recording (18 and 19 December).
const RECORDINGS_NS: (u64, u64) = (1_797_550_000_000_000_000, 1_797_700_000_000_000_000);

/// The top of a book after one event.
#[derive(Clone, Debug, PartialEq)]
struct Top {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
    spread: Option<f64>,
    /// `(bid quantity - ask quantity) / (bid quantity + ask quantity)`, as
    /// `TopOfBookImbalanceFitSignal` reads it.
    imbalance: Option<f64>,
}

/// The whole book after one event, and its top.
#[derive(Clone, Debug, PartialEq)]
struct State {
    /// The event's receive time.
    received_ns: u64,
    /// `Some(side)` when the event is a trade.
    trade: Option<(Side, f64)>,
    bids: Vec<(f64, f64)>,
    asks: Vec<(f64, f64)>,
    top: Top,
}

fn levels<'a>(levels: impl IntoIterator<Item = &'a monte_feed::FeedBookLevel>) -> Vec<(f64, f64)> {
    levels
        .into_iter()
        .map(|level| (level.price, level.quantity()))
        .collect()
}

/// The book after each event of `packets`, in order: each update goes to
/// the Engine as a packet of its own, so a socket read that holds a trade
/// and an image shows both steps. The state at the end of such a read is
/// its last event's.
fn states(packets: &[MarketDataPacket]) -> Vec<State> {
    let instrument = InstrumentId::from(ETH);
    let mut engine = MarketDataEngine::from_signal_configs(
        &crate::test_env::parity_signals(ETH),
        [instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut states = Vec::new();
    for packet in packets {
        for update in packet.updates() {
            let trade = update
                .as_trade_update()
                .map(|trade| (trade.side, trade.price));
            engine.on_packet_signal_notifications(MarketDataPacket::new(vec![update.clone()]));
            engine.on_before_end_of_packet();
            let feed = engine.feeds.get(&instrument).unwrap();
            let bids = levels(feed.buy_book().levels());
            let asks = levels(feed.sell_book().levels());
            let bid = bids.first().copied();
            let ask = asks.first().copied();
            let top = Top {
                bid,
                ask,
                spread: bid.zip(ask).map(|(bid, ask)| ask.0 - bid.0),
                imbalance: bid
                    .zip(ask)
                    .map(|(bid, ask)| (bid.1 - ask.1) / (bid.1 + ask.1)),
            };
            states.push(State {
                received_ns: packet.timestamp(),
                trade,
                bids,
                asks,
                top,
            });
            engine.on_after_packet();
        }
    }
    states
}

/// A checked-in recording's segments of one market.
fn fixture_segments(market_dir: &str) -> Vec<std::path::PathBuf> {
    segment_files(&fixture_root().join("phoenix/events").join(market_dir))
}

/// The recording's rows received in `[FIRST_NS, LAST_NS]`, in the order
/// they were received.
fn recorded_rows() -> Vec<Value> {
    let segment = fixture_segments("ETHUSDCP").remove(0);
    rows(&segment)
        .into_iter()
        .filter(|row| (FIRST_NS..=LAST_NS).contains(&(long(row, "receivedTimestampNs") as u64)))
        .collect()
}

fn long(row: &Value, name: &str) -> i64 {
    match record_field(row, name) {
        Value::Long(value) => *value,
        Value::Int(value) => i64::from(*value),
        Value::Union(_, inner) => match inner.as_ref() {
            Value::Int(value) => i64::from(*value),
            Value::Long(value) => *value,
            other => panic!("{name}: {other:?}"),
        },
        other => panic!("{name}: {other:?}"),
    }
}

fn payload(row: &Value) -> &[(String, Value)] {
    let Value::Union(_, payload) = record_field(row, "payload") else {
        panic!("payload")
    };
    let Value::Record(fields) = payload.as_ref() else {
        panic!("payload record")
    };
    fields
}

fn get<'a>(fields: &'a [(String, Value)], name: &str) -> &'a Value {
    &fields.iter().find(|(field, _)| field == name).unwrap().1
}

fn double(value: &Value) -> f64 {
    let Value::Double(value) = value else {
        panic!("{value:?}")
    };
    *value
}

fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Enum(_, text) => text.clone(),
        other => panic!("{other:?}"),
    }
}

fn side_levels(value: &Value) -> Vec<[f64; 2]> {
    let Value::Array(levels) = value else {
        panic!("{value:?}")
    };
    levels
        .iter()
        .map(|level| {
            let Value::Record(fields) = level else {
                panic!("{level:?}")
            };
            [double(get(fields, "price")), double(get(fields, "size"))]
        })
        .collect()
}

/// The frame Phoenix sent for an archived row: the image's levels as the
/// numbers it showed, or the trade's lots, slot and sequence number.
fn frame(row: &Value) -> String {
    let fields = payload(row);
    let seconds = long(row, "timestampNs") / 1_000_000_000;
    let slot = long(row, "slot");
    let index = long(row, "slotIndex");
    if fields.iter().any(|(name, _)| name == "bids") {
        return json!({
            "channel": "l2Book",
            "coin": "ETH",
            "timestamp": seconds,
            "slot": slot,
            "slotIndex": index,
            "bids": side_levels(get(fields, "bids")),
            "asks": side_levels(get(fields, "asks")),
        })
        .to_string();
    }
    let number = |name: &str| match get(fields, name) {
        Value::Long(value) => value.to_string(),
        Value::Int(value) => value.to_string(),
        other => panic!("{name}: {other:?}"),
    };
    let side = match text(get(fields, "side")).as_str() {
        "Buy" => "bid",
        "Sell" => "ask",
        other => panic!("{other}"),
    };
    json!({
        "channel": "trades",
        "symbol": "ETH",
        "trades": [{
            "slot": slot.to_string(),
            "slotIndex": index,
            "timestamp": seconds.to_string(),
            "symbol": "ETH",
            "taker": text(get(fields, "taker")),
            "tradeSequenceNumber": number("tradeSequenceNumber"),
            "side": side,
            "baseLotsFilled": number("baseLots"),
            "quoteLotsFilled": number("quoteLots"),
            "feeInQuoteLots": number("feeInQuoteLots"),
            "numFills": number("numFills").parse::<u64>().unwrap(),
        }],
    })
    .to_string()
}

/// The receive time of trade `id` in the recording.
fn trade_received(rows: &[Value], id: &str) -> u64 {
    rows.iter()
        .find(|row| {
            let fields = payload(row);
            fields.iter().any(|(name, value)| {
                name == "tradeId" && matches!(value, Value::String(text) if text == id)
            })
        })
        .map(|row| long(row, "receivedTimestampNs") as u64)
        .unwrap_or_else(|| panic!("no trade {id}"))
}

fn at(states: &[State], received_ns: u64) -> usize {
    states
        .iter()
        .position(|state| state.received_ns == received_ns)
        .unwrap_or_else(|| panic!("no event at {received_ns}"))
}

/// The ETH recording's book around trades 1565154 to 1565159, event by
/// event in the order the rows were received, is the same on the live
/// stream (the recorder fed the frames those rows came from) as in replay
/// of the checked-in segment. Two images arrive after a trade but are
/// older than it, and each puts the traded size back until the next image.
#[test]
fn eth_older_images_after_a_trade_restore_the_book_live_and_in_replay() {
    let rows = recorded_rows();
    let reader = HistoricalMarketDataReader::new(Some(fixture_root())).unwrap();
    let replayed = reader
        .load_packets(&InstrumentId::from(ETH), FIRST_NS, LAST_NS + 1)
        .unwrap();
    let mut reads: Vec<Vec<String>> = Vec::new();
    let mut last_received = None;
    for row in &rows {
        let received = long(row, "receivedTimestampNs");
        if last_received == Some(received) {
            reads.last_mut().unwrap().push(frame(row));
        } else {
            reads.push(vec![frame(row)]);
        }
        last_received = Some(received);
    }
    assert_eq!(rows.len(), 19);
    // One read holds trade 1565158 and an image.
    assert_eq!(reads.len(), 18);
    assert_eq!(replayed.len(), reads.len());
    let replay = states(&replayed);
    assert_eq!(replay.len(), rows.len());

    // 1565155, a sell at 1,551.3: the bids above it go, and the book
    // holds no 1,551.3 level to reduce.
    let t1565155 = at(&replay, trade_received(&rows, "1565155"));
    assert_eq!(replay[t1565155].trade, Some((Side::Sell, 1551.3)));
    assert_eq!(replay[t1565155].top.bid, Some((1550.9, 42.065)));
    assert_eq!(replay[t1565155].top.ask, Some((1552.1, 4.624)));
    // 117.598 ms later the image of slot 483281368 (index 198) arrives:
    // older than the trade (483281369, 22), newer than the last image
    // (483281363, 211). It puts 1,551.3 back with 7.386 displayed.
    let restored = &replay[t1565155 + 1];
    assert_eq!(
        restored.received_ns - replay[t1565155].received_ns,
        117_598_248
    );
    assert_eq!(restored.trade, None);
    assert_eq!(restored.top.bid, Some((1551.3, 7.386)));
    assert_eq!(restored.top.ask, Some((1551.4, 1.105)));

    // 1565156, a buy at 1,549.7 under that image's 1,551.3 bid: kept as
    // a buy at its price, and every bid above it is cleared.
    let t1565156 = at(&replay, trade_received(&rows, "1565156"));
    assert_eq!(t1565156, t1565155 + 2);
    assert_eq!(replay[t1565156].trade, Some((Side::Buy, 1549.7)));
    assert_eq!(replay[t1565156].top.bid, Some((1549.7, 1.0)));
    assert_eq!(replay[t1565156].top.ask, Some((1551.4, 1.105)));

    // 1565157, a buy at 1,548.8; the image of slot 483281375 (index 479),
    // older than the trade (483281376, 78), arrives 188.935 ms later.
    let t1565157 = at(&replay, trade_received(&rows, "1565157"));
    assert_eq!(replay[t1565157].trade, Some((Side::Buy, 1548.8)));
    assert_eq!(replay[t1565157].top.bid, Some((1548.7, 0.5)));
    assert_eq!(replay[t1565157].top.ask, Some((1549.2, 0.255)));
    let restored = &replay[t1565157 + 1];
    assert_eq!(
        restored.received_ns - replay[t1565157].received_ns,
        188_934_814
    );
    assert_eq!(restored.top.bid, Some((1548.5, 0.15)));
    assert_eq!(restored.top.ask, Some((1548.8, 0.255)));

    // 1565158 and an older image (483281385, 399) in one read: the trade
    // clears the asks under 1,549.6, and the image after it in the read
    // shows the book as of its slot, which is what the read ends with.
    let t1565158 = at(&replay, trade_received(&rows, "1565158"));
    assert_eq!(replay[t1565158].trade, Some((Side::Buy, 1549.6)));
    assert!(replay[t1565158].top.ask.unwrap().0 >= 1549.6);
    assert_eq!(
        replay[t1565158 + 1].received_ns,
        replay[t1565158].received_ns
    );
    assert_eq!(replay[t1565158 + 1].top.bid, Some((1549.3, 0.15)));
    assert_eq!(replay[t1565158 + 1].top.ask, Some((1549.6, 0.255)));

    // An image is the whole book as of its slot: the book after each of
    // these older images is that image (as deep as the Engine keeps it,
    // `max_book_depth_bps`), the trade not re-applied.
    for restored in [t1565155 + 1, t1565157 + 1, t1565158 + 1] {
        let row = rows
            .iter()
            .rfind(|row| long(row, "receivedTimestampNs") as u64 == replay[restored].received_ns)
            .unwrap();
        let image = |side| {
            side_levels(get(payload(row), side))
                .into_iter()
                .map(|[price, size]| (price, size))
                .collect::<Vec<_>>()
        };
        for (held, side) in [
            (&replay[restored].bids, "bids"),
            (&replay[restored].asks, "asks"),
        ] {
            assert!(held.len() > 10, "{side}: {held:?}");
            assert!(image(side).starts_with(held), "{side}: {held:?}");
        }
    }

    // The live stream: the recorder fed the same frames, one socket read
    // for each receive time, publishes what replay of its own archive
    // builds, and the book event by event is the recording's.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut steps: Vec<Step> = acks(&["ETH"]).into_iter().map(Step::Send).collect();
    steps.push(Step::Wait(Duration::from_millis(200)));
    for read in reads {
        steps.push(match read.len() {
            1 => Step::Send(read.into_iter().next().unwrap()),
            _ => Step::Batch(read),
        });
        steps.push(Step::Wait(Duration::from_millis(100)));
    }
    let ws_url = runtime.block_on(phoenix_socket(&["ETH"], steps, true));
    let (nats_url, payloads) = capturing_nats();
    let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
    run_phoenix(
        &runtime,
        "phoenix_eth_older_images",
        &["ETH"],
        &ws_url,
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root, error| {
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            std::thread::sleep(std::time::Duration::from_millis(300));
            assert_live_is_replay(root, &payloads, (before_ns, after_ns), &[(ETH, 18)]);
            let live: Vec<MarketDataPacket> = payloads
                .lock()
                .unwrap()
                .iter()
                .filter_map(|payload| parse_market_data_envelope(payload).unwrap())
                .filter(|envelope| envelope.meta.instrument.as_str() == ETH)
                .filter_map(|envelope| envelope.packet)
                .collect();
            let live = states(&live);
            assert_eq!(live.len(), replay.len());
            for (event, (live, replayed)) in live.iter().zip(&replay).enumerate() {
                assert_eq!(live.trade, replayed.trade, "event {event}");
                assert_eq!(live.top, replayed.top, "event {event}");
                assert_eq!(live.bids, replayed.bids, "event {event}");
                assert_eq!(live.asks, replayed.asks, "event {event}");
            }
        },
    );
}

/// A trade, its id, side and price, from the archive.
#[derive(Debug)]
struct Print {
    id: String,
    side: Side,
    price: f64,
    key: (i64, i64),
}

/// One market's archived trades, and the images with levels on both sides
/// in `(slot, slotIndex)` order. Rows the recorder made (slot 0) and images
/// without a `slotIndex` have no place in that order and are left out.
fn prints_and_images(market_dir: &str) -> (Vec<Print>, Vec<((i64, i64), f64, f64)>) {
    let mut prints = Vec::new();
    let mut images = Vec::new();
    for segment in fixture_segments(market_dir) {
        for row in rows(&segment) {
            let slot = long(&row, "slot");
            // A plain int in files from before the index was nullable.
            let index = match record_field(&row, "slotIndex") {
                Value::Union(0, _) => continue,
                _ => long(&row, "slotIndex"),
            };
            let key = (slot, index);
            let fields = payload(&row);
            if fields.iter().any(|(name, _)| name == "bids") {
                let (bids, asks) = (
                    side_levels(get(fields, "bids")),
                    side_levels(get(fields, "asks")),
                );
                if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
                    images.push((key, bid[0], ask[0]));
                }
            } else if slot > 0 {
                prints.push(Print {
                    id: text(get(fields, "tradeId")),
                    side: match text(get(fields, "side")).as_str() {
                        "Buy" => Side::Buy,
                        _ => Side::Sell,
                    },
                    price: double(get(fields, "price")),
                    key,
                });
            }
        }
    }
    images.sort_by_key(|(key, _, _)| *key);
    (prints, images)
}

/// The prints the images around them do not explain. A print is explained
/// when it is at or through the taker's touch of the image just before it
/// in `(slot, slotIndex)` order (a buy at or above that ask, a sell at or
/// below that bid), or between that touch and the same touch of the image
/// just after it. A print with no image on one side is not judged.
fn unexplained(prints: &[Print], images: &[((i64, i64), f64, f64)]) -> Vec<String> {
    let mut flagged = Vec::new();
    for print in prints {
        let after = images.partition_point(|(key, _, _)| *key < print.key);
        let (Some(before), Some(after)) = (
            after.checked_sub(1).map(|index| &images[index]),
            images.get(after),
        ) else {
            continue;
        };
        let touch = |image: &((i64, i64), f64, f64)| match print.side {
            Side::Buy => image.2,
            Side::Sell => image.1,
        };
        let (touch_before, touch_after) = (touch(before), touch(after));
        let through = match print.side {
            Side::Buy => print.price >= touch_before,
            Side::Sell => print.price <= touch_before,
        };
        let between = print.price >= touch_before.min(touch_after)
            && print.price <= touch_before.max(touch_after);
        if !through && !between {
            flagged.push(print.id.clone());
        }
    }
    flagged
}

/// Prints the images do not explain stay identifiable, and are kept as
/// Phoenix sent them: ETH's 1565156 (a buy at 1,549.7 under the 1,551.3
/// bid of the image before it) and 1565159 (a buy at 1,549.53, under both
/// images' asks) are flagged; replay gives each once, with its side and
/// price, and no other trade. Every SOL and BTC print in the recordings is
/// explained.
#[test]
fn prints_the_images_do_not_explain_are_flagged_and_kept_as_sent() {
    for (market_dir, expected) in [
        ("ETHUSDCP", vec!["1565156", "1565159"]),
        ("SOLUSDCP", vec![]),
        ("BTCUSDCP", vec![]),
    ] {
        let (prints, images) = prints_and_images(market_dir);
        assert!(!prints.is_empty(), "{market_dir}");
        assert_eq!(unexplained(&prints, &images), expected, "{market_dir}");

        let instrument = InstrumentId::from(format!("PHOENIX.{market_dir}").as_str());
        let replayed: Vec<_> = HistoricalMarketDataReader::new(Some(fixture_root()))
            .unwrap()
            .load_packets(&instrument, RECORDINGS_NS.0, RECORDINGS_NS.1)
            .unwrap()
            .into_iter()
            .flat_map(MarketDataPacket::into_updates)
            .filter_map(|update| {
                update
                    .as_trade_update()
                    .map(|trade| (trade.side, trade.price))
            })
            .collect();
        let archived: Vec<_> = prints
            .iter()
            .map(|print| (print.side, print.price))
            .collect();
        assert_eq!(replayed, archived, "{market_dir}");
    }
    let (prints, _) = prints_and_images("ETHUSDCP");
    let print = |id| prints.iter().find(|print| print.id == id).unwrap();
    assert_eq!(
        (print("1565156").side, print("1565156").price),
        (Side::Buy, 1549.7)
    );
    assert_eq!(print("1565159").side, Side::Buy);
}
