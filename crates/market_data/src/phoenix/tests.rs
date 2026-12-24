use super::parse::MarketUnits;

/// Phoenix's market units for the December 2026 funding fixtures and
/// synthetic scenarios. Pin the grid independently of today's listings.
pub(super) fn units(symbol: &str) -> MarketUnits {
    let (tick_size_quote_lots, base_lots_decimals) = match symbol {
        "SOL" => (100, 2),
        "BTC" => (100, 4),
        "ETH" | "GOLD" => (100, 3),
        "ORCA" => (10, 1),
        _ => panic!("no funding test grid for {symbol}"),
    };
    MarketUnits {
        tick_size_quote_lots,
        base_lots_decimals,
    }
}

use serde_json::json;

pub(super) fn ack_of(text: &str) -> super::parse::WireAck<'_> {
    serde_json::from_str(text).unwrap()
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

/// A local venue drives the actual statistics loop and both background
/// writers. A broken price must not lose a funding step, and a broken
/// counter must not prevent a later valid mark from being archived.
#[test]
fn a_socket_close_finalizes_both_streams_and_preserves_valid_fields() {
    use super::archive::{Archive, Segments};
    use super::research::{funding::ReadOptions, mark::MarkReader};
    use crate::test_env::{batched_socket, run_until_done, serve_json, with_recorder_env};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let api = rt.block_on(serve_json(|path, _| {
        if path == "/v1/view/exchange" {
            (
                200,
                json!({"markets":[{"symbol":"kBONK","assetId":87,"marketStatus":"active",
                "marketPubkey":"test","tickSize":100,"baseLotsDecimals":-2}]}),
            )
        } else {
            (404, json!({}))
        }
    }));
    let frame = |slot: u32, counter: &str, price: serde_json::Value| {
        json!({
            "channel":"marketStatsV2","slot":slot,"slotIndex":1,"symbols":["kBONK"],
            "stats":[{"symbol":"kBONK","timestamp":1797584400,"cumulativeFundingQuoteLotsPerBaseLot":counter,
                       "markPrice":price,"markPriceSlot":slot, "oraclePrice":0.012}]
        })
    };
    let socket = rt.block_on(batched_socket(
        1,
        vec![vec![
            serde_json::from_str(&stats_ack(&["kBONK"])).unwrap(),
            frame(10, "100", json!(0.012)),
            frame(11, "107", json!(-1)),
            frame(12, "bad", json!(0.013)),
            frame(13, "111", json!(0.014)),
        ]],
    ));
    with_recorder_env(
        "phoenix_statistics",
        &[json!({"symbol":"kBONK"})],
        &[
            ("PHOENIX_REST_URL", Some(&api)),
            ("PHOENIX_WS_URL", Some(&socket)),
        ],
        |root| {
            let err = run_until_done(&rt, super::run_stats_from_env).unwrap_err();
            assert!(
                format!("{err:#}").contains("closed by the venue"),
                "{err:#}"
            );
            let data = root.join("market_data");
            let archive = Archive::open(&data).unwrap();
            let funding = archive
                .funding_rows("KBONKUSDCP", Segments::Finalized)
                .unwrap();
            assert_eq!(
                funding.iter().filter_map(|r| r.step).collect::<Vec<_>>(),
                [7]
            );
            let marks = MarkReader::open(&data, "kBONK", ReadOptions::default()).unwrap();
            assert_eq!(
                marks
                    .rows()
                    .iter()
                    .map(|r| r.mark_price.as_str())
                    .collect::<Vec<_>>(),
                ["0.012", "0.013", "0.014"]
            );
            assert!(!data.join("phoenix/events").exists());
        },
    );
}
