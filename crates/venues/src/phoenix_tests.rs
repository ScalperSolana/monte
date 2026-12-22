use super::*;
use serde_json::{Value, json};

/// Every market `GET /v1/view/exchange/markets` listed on 2026-12-18
/// (05:21 UTC, 125 markets), trimmed to the fields read here plus fees.
const LIVE_MARKETS: &str = include_str!("testdata/phoenix_exchange_markets.json");
/// ORCA, GOLD and EURUSD from the same response, verbatim.
const VERBATIM_MARKETS: &str = include_str!("testdata/phoenix_exchange_markets_verbatim.json");

fn markets() -> Vec<ApiMarket<'static>> {
    parse_markets(LIVE_MARKETS).unwrap()
}

fn strings(symbols: &[&str]) -> Vec<String> {
    symbols.iter().map(|symbol| (*symbol).to_owned()).collect()
}

fn resolve_one(symbol: &str) -> Result<MarketDefinition, String> {
    Ok(resolve(&strings(&[symbol]), &markets())?
        .definitions
        .remove(0))
}

#[test]
fn markets_are_named_by_the_rule() {
    for (symbol, instrument) in [
        ("SOL", "PHOENIX.SOLUSDCP"),
        ("BTC", "PHOENIX.BTCUSDCP"),
        ("ETH", "PHOENIX.ETHUSDCP"),
        ("ORCA", "PHOENIX.ORCAUSDCP"),
        ("kBONK", "PHOENIX.KBONKUSDCP"),
        ("kPEPE", "PHOENIX.KPEPEUSDCP"),
        ("kSHIB", "PHOENIX.KSHIBUSDCP"),
        ("GOLD", "PHOENIX.GOLDUSDCP"),
        ("EURUSD", "PHOENIX.EURUSDUSDCP"),
    ] {
        assert_eq!(instrument_id(symbol).unwrap(), instrument, "{symbol}");
        let definition = resolve_one(symbol).unwrap();
        assert_eq!(definition.instrument, instrument, "{symbol}");
        assert_eq!(definition.venue_symbol, symbol);
        assert_eq!(definition.market_dir(), definition.symbol(), "{symbol}");
        assert!(monte_core::is_perp_instrument(instrument), "{instrument}");
    }
}

/// Every listed market resolves at once, so no two share a name, and
/// every name is a perp in Monte's eyes without a core change.
#[test]
fn every_listed_market_resolves_to_its_own_name() {
    let markets = markets();
    assert_eq!(markets.len(), 125);
    let symbols: Vec<String> = markets.iter().map(|m| m.symbol.to_string()).collect();
    let resolved = resolve(&symbols, &markets).unwrap();
    assert!(resolved.skipped.is_empty(), "{:?}", resolved.skipped);
    let definitions = resolved.definitions;
    let names: BTreeSet<&str> = definitions.iter().map(|d| d.instrument.as_str()).collect();
    assert_eq!(names.len(), 125);
    for definition in &definitions {
        let symbol = definition.symbol();
        assert!(symbol.ends_with("USDCP"), "{symbol}");
        assert!(
            symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
            "{symbol}"
        );
        assert!(monte_core::is_perp_instrument(&definition.instrument));
        assert_eq!(
            monte_core::canonical_id(&definition.instrument),
            definition.instrument
        );
    }
}

#[test]
fn steps_come_from_tick_size_and_base_lot_decimals() {
    for (symbol, tick_size, decimals, price_tick, quantity_step) in [
        ("SOL", 100, 2, "0.01", "0.01"),
        ("BTC", 100, 4, "1", "0.0001"),
        ("ETH", 100, 3, "0.1", "0.001"),
        ("ORCA", 10, 1, "0.0001", "0.1"),
        ("GOLD", 100, 3, "0.1", "0.001"),
        // Negative decimals: a base lot is 100 kBONK. Checked on the
        // live book on 2026-12-18: 84 levels, every price a multiple of
        // 0.000001 and every size of 100.
        ("kBONK", 100, -2, "0.000001", "100"),
        ("EURUSD", 1, 1, "0.00001", "0.1"),
    ] {
        let definition = resolve_one(symbol).unwrap();
        assert_eq!(definition.tick_size_quote_lots, tick_size, "{symbol}");
        assert_eq!(definition.base_lots_decimals, decimals, "{symbol}");
        assert_eq!(definition.price_tick, price_tick, "{symbol}");
        assert_eq!(definition.quantity_step, quantity_step, "{symbol}");
    }
}

/// `text` as `(digits, decimals)`: `"0.0001"` is `(1, 4)`.
fn exact(text: &str) -> (u128, u32) {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    assert!(!fraction.ends_with('0'), "{text}");
    let digits = format!("{whole}{fraction}").parse().unwrap();
    (digits, u32::try_from(fraction.len()).unwrap())
}

/// For every listed market, `price_tick * 10^6 ==
/// tick_size_quote_lots * 10^d` and `quantity_step * 10^d == 1`, checked
/// in integers.
#[test]
fn every_listed_market_has_exact_steps() {
    let markets = markets();
    let symbols: Vec<String> = markets.iter().map(|m| m.symbol.to_string()).collect();
    for definition in resolve(&symbols, &markets).unwrap().definitions {
        let d = i32::from(definition.base_lots_decimals);
        let (price, price_decimals) = exact(&definition.price_tick);
        let (size, size_decimals) = exact(&definition.quantity_step);
        // price * 10^(6 - price_decimals) == tick_size_quote_lots * 10^d,
        // both sides brought to one exponent.
        let left_exp = 6 - i32::try_from(price_decimals).unwrap();
        let shift = left_exp.min(d);
        let scale = |value: u128, exp: i32| value * 10u128.pow((exp - shift) as u32);
        assert_eq!(
            scale(price, left_exp),
            scale(u128::from(definition.tick_size_quote_lots), d),
            "{}",
            definition.venue_symbol
        );
        // size * 10^(d - size_decimals) == 1.
        let size_exp = d - i32::try_from(size_decimals).unwrap();
        if size_exp >= 0 {
            assert_eq!(size * 10u128.pow(size_exp as u32), 1);
        } else {
            assert_eq!(size, 10u128.pow(size_exp.unsigned_abs()));
        }
    }
}

#[test]
fn scaled_decimal_shifts_without_floats() {
    for (mantissa, exponent, expected) in [
        (100, -4, Some("0.01")),
        (100, -2, Some("1")),
        (10, -5, Some("0.0001")),
        (1, -5, Some("0.00001")),
        (100, -8, Some("0.000001")),
        (1, 2, Some("100")),
        (1, 0, Some("1")),
        (125, -1, Some("12.5")),
        (u64::MAX, 0, Some("18446744073709551615")),
        (u64::MAX, 1, None),
        (1, 20, None),
    ] {
        assert_eq!(
            scaled_decimal(mantissa, exponent).as_deref(),
            expected,
            "{mantissa}e{exponent}"
        );
    }
}

#[test]
fn a_definition_records_what_reading_the_market_needs() {
    let definition = resolve_one("SOL").unwrap();
    assert_eq!(
        definition,
        MarketDefinition {
            schema_version: 1,
            instrument: "PHOENIX.SOLUSDCP".to_owned(),
            venue_symbol: "SOL".to_owned(),
            asset_id: 0,
            market_pubkey: "71Si24E4uc3oCaPbPZTozC1ptSNNqygjjebxSmErSsC2".to_owned(),
            base: "SOL".to_owned(),
            quote: "USDC".to_owned(),
            tick_size_quote_lots: 100,
            base_lots_decimals: 2,
            price_tick: "0.01".to_owned(),
            quantity_step: "0.01".to_owned(),
            asset_class: Some("crypto".to_owned()),
        }
    );
    assert_eq!(definition.symbol(), "SOLUSDCP");
    let encoded = serde_json::to_string(&definition).unwrap();
    // Segment headers carry these names, so they are pinned.
    assert!(
        encoded.contains(r#""tick_size_quote_lots":100"#),
        "{encoded}"
    );
    assert!(!encoded.contains(r#""tick_size":"#), "{encoded}");
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&encoded).unwrap(),
        definition
    );
    // FX markets carry no asset class, and the field is left out.
    let eurusd = resolve_one("EURUSD").unwrap();
    assert_eq!(eurusd.asset_class, None);
    let serialized: Value = serde_json::to_value(&eurusd).unwrap();
    assert!(serialized.get("asset_class").is_none());
    // Readers refuse a field they do not know.
    let mut unknown = serde_json::to_value(&definition).unwrap();
    unknown["book_channel"] = json!("l2Book");
    assert!(serde_json::from_value::<MarketDefinition>(unknown).is_err());
}

/// The response's real nested shape (metadata, leverage tiers, commodity
/// metadata, a null asset class) parses into the borrowed markets.
#[test]
fn verbatim_markets_parse() {
    let markets = parse_markets(VERBATIM_MARKETS).unwrap();
    let symbols: Vec<String> = markets.iter().map(|m| m.symbol.to_string()).collect();
    assert_eq!(symbols, ["ORCA", "GOLD", "EURUSD"]);
    let definitions = resolve(&symbols, &markets).unwrap().definitions;
    assert_eq!(definitions[0].asset_id, 96);
    assert_eq!(definitions[1].asset_class.as_deref(), Some("commodities"));
    assert_eq!(definitions[2].asset_class, None);
    assert!(matches!(markets[0].symbol, Cow::Borrowed(_)));
}

/// An escaped string still parses: the fields are `Cow`, not `&str`.
#[test]
fn escaped_strings_parse() {
    let body = r#"[{"symbol":"\u0053OL","assetId":0,"marketStatus":"active",
            "marketPubkey":"71Si24E4uc3oCaPbPZTozC1ptSNNqygjjebxSmErSsC2",
            "tickSize":100,"baseLotsDecimals":2}]"#;
    let markets = parse_markets(body).unwrap();
    let definitions = resolve(&strings(&["SOL"]), &markets).unwrap().definitions;
    assert_eq!(definitions[0].instrument, "PHOENIX.SOLUSDCP");
    assert_eq!(definitions[0].asset_class, None);
}

#[test]
fn an_unlisted_symbol_is_skipped() {
    for symbol in ["NOPE", "SOLUSDC", "SOL-PERP", " SOL", "xyz:SOL"] {
        let resolved = resolve(&strings(&["BTC", symbol]), &markets()).unwrap();
        assert_eq!(resolved.definitions.len(), 1, "{symbol}");
        assert_eq!(resolved.definitions[0].venue_symbol, "BTC");
        assert_eq!(resolved.skipped.len(), 1, "{symbol}");
        assert!(
            resolved.skipped[0].contains("lists no market"),
            "{symbol}: {:?}",
            resolved.skipped
        );
        // Alone, nothing is left to record.
        let error = resolve_one(symbol).unwrap_err();
        assert!(error.contains("no requested market left"), "{error}");
        assert!(error.contains("lists no market"), "{symbol}: {error}");
    }
    // Symbols are case-sensitive, and the reason names the listed one.
    let resolved = resolve(&strings(&["SOL", "kbonk"]), &markets()).unwrap();
    assert_eq!(
        resolved.skipped,
        ["PHOENIX lists no market kbonk (symbols are case-sensitive: Phoenix lists kBONK)"]
    );
    assert!(
        resolve_one("sol")
            .unwrap_err()
            .contains("Phoenix lists SOL")
    );
}

fn with_market(symbol: &str, edit: impl Fn(&mut Value)) -> Value {
    let mut markets: Value = serde_json::from_str(LIVE_MARKETS).unwrap();
    for market in markets.as_array_mut().unwrap() {
        if market["symbol"] == symbol {
            edit(market);
        }
    }
    markets
}

fn resolve_edited(markets: &Value, symbol: &str) -> Result<Resolved, String> {
    let body = markets.to_string();
    resolve(&strings(&[symbol]), &parse_markets(&body)?)
}

/// A paused, closed or delisted market is skipped with its reason, and
/// the other requested markets are still recorded; alone, it leaves
/// nothing to record.
#[test]
fn a_market_that_is_not_trading_is_skipped() {
    for (status, shown) in [
        ("paused", "paused"),
        ("closed", "closed"),
        ("tombstoned", "tombstoned"),
        ("uninitialized", "uninitialized"),
        ("haltedForever", "an unknown status"),
        ("Active", "an unknown status"),
    ] {
        let markets = with_market("ORCA", |m| m["marketStatus"] = json!(status));
        let body = markets.to_string();
        let resolved = resolve(
            &strings(&["SOL", "ORCA", "BTC"]),
            &parse_markets(&body).unwrap(),
        )
        .unwrap();
        let recorded: Vec<&str> = resolved
            .definitions
            .iter()
            .map(|d| d.venue_symbol.as_str())
            .collect();
        assert_eq!(recorded, ["SOL", "BTC"], "{status}");
        let reason = format!(
            "PHOENIX market ORCA is neither active nor postOnly ({shown}), so it cannot be recorded"
        );
        assert_eq!(resolved.skipped, std::slice::from_ref(&reason));
        let alone = resolve_edited(&markets, "ORCA").unwrap_err();
        assert!(alone.ends_with(&reason), "{alone}");
    }
}

/// A post-only market takes resting orders only; its book is live, so it
/// is recorded.
#[test]
fn a_post_only_market_is_recorded() {
    let markets = with_market("ORCA", |m| m["marketStatus"] = json!("postOnly"));
    let resolved = resolve_edited(&markets, "ORCA").unwrap();
    assert!(resolved.skipped.is_empty());
    assert_eq!(resolved.definitions[0].instrument, "PHOENIX.ORCAUSDCP");
}

/// A symbol Phoenix lists twice resolves to its active entry, wherever
/// it sits in the list.
#[test]
fn a_symbol_listed_twice_prefers_its_active_entry() {
    let mut markets: Value = serde_json::from_str(LIVE_MARKETS).unwrap();
    let list = markets.as_array_mut().unwrap();
    let sol = list.iter().position(|m| m["symbol"] == "SOL").unwrap();
    let mut stale = list[sol].clone();
    stale["marketStatus"] = json!("tombstoned");
    stale["assetId"] = json!(4_000);
    list.insert(0, stale);
    let resolved = resolve_edited(&markets, "SOL").unwrap();
    assert_eq!(resolved.definitions[0].asset_id, 0);
    // A post-only entry beats a paused one.
    let mut markets: Value = serde_json::from_str(LIVE_MARKETS).unwrap();
    let list = markets.as_array_mut().unwrap();
    let sol = list.iter().position(|m| m["symbol"] == "SOL").unwrap();
    list[sol]["marketStatus"] = json!("paused");
    let mut post_only = list[sol].clone();
    post_only["marketStatus"] = json!("postOnly");
    post_only["assetId"] = json!(4_001);
    list.push(post_only);
    let resolved = resolve_edited(&markets, "SOL").unwrap();
    assert_eq!(resolved.definitions[0].asset_id, 4_001);
}

#[test]
fn bad_units_and_keys_are_refused() {
    let zero_tick = with_market("SOL", |m| m["tickSize"] = json!(0));
    assert!(
        resolve_edited(&zero_tick, "SOL")
            .unwrap_err()
            .contains("zero tickSize")
    );
    let huge_size = with_market("SOL", |m| m["baseLotsDecimals"] = json!(-127));
    assert!(
        resolve_edited(&huge_size, "SOL")
            .unwrap_err()
            .contains("size step overflows")
    );
    let bad_key = with_market("SOL", |m| m["marketPubkey"] = json!("0xnot-a-key"));
    assert!(
        resolve_edited(&bad_key, "SOL")
            .unwrap_err()
            .contains("malformed marketPubkey")
    );
    let negative_tick = with_market("SOL", |m| m["tickSize"] = json!(-1));
    assert!(resolve_edited(&negative_tick, "SOL").is_err());
    // 44 characters of the alphabet, but 58^44 - 1 needs 33 bytes.
    let long_key = with_market("SOL", |m| m["marketPubkey"] = json!("z".repeat(44)));
    assert!(
        resolve_edited(&long_key, "SOL")
            .unwrap_err()
            .contains("malformed marketPubkey")
    );
}

#[test]
fn a_market_key_decodes_to_exactly_32_bytes() {
    for key in [
        // SOL's market account.
        "71Si24E4uc3oCaPbPZTozC1ptSNNqygjjebxSmErSsC2",
        // 32 bytes of 0xff.
        "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG",
        // A zero byte, then 31 bytes of 0xff.
        "14uQeVj5tqViQh7yWWGStvkEG1Zmhx6uasJtWCJziofL",
        // 32 zero bytes (the system program).
        "11111111111111111111111111111111",
    ] {
        assert_eq!(
            base58_decode(key).map(|bytes| bytes.len()),
            Some(32),
            "{key}"
        );
        assert!(is_base58_pubkey(key), "{key}");
    }
    assert_eq!(
        base58_decode("14uQeVj5tqViQh7yWWGStvkEG1Zmhx6uasJtWCJziofL").unwrap()[..2],
        [0x00, 0xff]
    );
    for (key, bytes) in [
        // 31 bytes of 0xff.
        ("4uQeVj5tqViQh7yWWGStvkEG1Zmhx6uasJtWCJziofL", 31),
        // Ten zero bytes, then 23 bytes of 0xff.
        ("11111111116HgC8KRBEhXYbF4riJyJFLSHt32XBnGv", 33),
        // Each leading `1` is a zero byte.
        ("111111111111111111111111111111111", 33),
        ("1111111111111111111111111111111", 31),
        ("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", 33),
    ] {
        assert_eq!(base58_decode(key).map(|b| b.len()), Some(bytes), "{key}");
        assert!(!is_base58_pubkey(key), "{key}");
    }
    // A real key with one character swapped for one base58 leaves out.
    let real = "71Si24E4uc3oCaPbPZTozC1ptSNNqygjjebxSmErSsC2";
    for bad in ['0', 'O', 'I', 'l', '-', '+'] {
        let key = format!("{bad}{}", &real[1..]);
        assert_eq!(base58_decode(&key), None, "{key}");
        assert!(!is_base58_pubkey(&key), "{key}");
    }
    assert_eq!(base58_decode(""), Some(Vec::new()));
    assert_eq!(base58_decode("2"), Some(vec![1]));
    assert_eq!(base58_decode("5Q"), Some(vec![0xff]));
    assert_eq!(base58_decode("5R"), Some(vec![0x01, 0x00]));
}

#[test]
fn requests_are_checked() {
    let markets = markets();
    assert!(
        resolve(&[], &markets)
            .unwrap_err()
            .contains("must not be empty")
    );
    assert_eq!(
        resolve(&strings(&["SOL", "BTC", "SOL"]), &markets).unwrap_err(),
        "PHOENIX market SOL is listed twice"
    );
    let both = resolve(&strings(&["ORCA", "SOL"]), &markets)
        .unwrap()
        .definitions;
    assert_eq!(both[0].venue_symbol, "ORCA");
    assert_eq!(both[1].venue_symbol, "SOL");
}

/// The startup read takes only the requested entries in full: an odd
/// entry for another market fails nothing, an odd requested one skips
/// that market alone with the reason, and integers may be numbers or
/// decimal strings.
#[test]
fn the_market_list_is_read_one_requested_entry_at_a_time() {
    let mut markets: Value = serde_json::from_str(LIVE_MARKETS).unwrap();
    for market in markets.as_array_mut().unwrap() {
        match market["symbol"].as_str().unwrap() {
            "GOLD" => market["tickSize"] = json!("not a number"),
            "ETH" => market["baseLotsDecimals"] = json!([3]),
            "SOL" => {
                market["tickSize"] = json!("100");
                market["assetId"] = json!("0");
                market["baseLotsDecimals"] = json!("2");
            }
            "BTC" => market["baseLotsDecimals"] = json!("-129"),
            _ => {}
        }
    }
    let list = markets.as_array_mut().unwrap();
    list.push(json!({"no": "symbol"}));
    list.push(json!(42));
    let body = markets.to_string();
    assert!(parse_markets(&body).is_err(), "the strict read fails");
    let symbols = strings(&["SOL", "ETH", "BTC", "ORCA", "kbonk"]);
    let list = parse_requested_markets(&body, &symbols).unwrap();
    let read: BTreeSet<&str> = list.markets.iter().map(|m| m.symbol.as_ref()).collect();
    assert_eq!(
        read,
        BTreeSet::from(["ORCA", "SOL", "kBONK"]),
        "requested, or one in case"
    );
    let resolved = resolve_list(&symbols, &list).unwrap();
    let recorded: Vec<&str> = resolved
        .definitions
        .iter()
        .map(|d| d.venue_symbol.as_str())
        .collect();
    assert_eq!(recorded, ["SOL", "ORCA"]);
    assert_eq!(resolved.definitions[0], resolve_one("SOL").unwrap());
    assert_eq!(resolved.skipped.len(), 3, "{:?}", resolved.skipped);
    assert!(resolved.skipped[0].starts_with("PHOENIX lists ETH in an entry that cannot be read"));
    assert!(resolved.skipped[1].starts_with("PHOENIX lists BTC in an entry that cannot be read"));
    assert!(
        resolved.skipped[1].contains("out of range"),
        "{:?}",
        resolved.skipped
    );
    assert!(resolved.skipped[2].contains("Phoenix lists kBONK"));
    assert!(parse_requested_markets("{}", &symbols).is_err());
}

/// Two listed symbols that one name would join are refused.
#[test]
fn symbols_one_name_would_join_are_refused() {
    let mut markets = markets();
    let mut twin = markets[0].clone();
    twin.symbol = Cow::Owned(twin.symbol.to_ascii_lowercase());
    let lower = twin.symbol.to_string();
    let upper = markets[0].symbol.to_string();
    markets.push(twin);
    let error = resolve(&[upper.clone(), lower.clone()], &markets).unwrap_err();
    assert!(error.contains("would both be"), "{error}");
}

/// The fees in `fees.rs` are those the venue reports: 0.5 / 3.5 bps on
/// every market with an asset class, a tenth of that on FX markets.
#[test]
fn listed_fees_match_the_default() {
    let markets: Value = serde_json::from_str(LIVE_MARKETS).unwrap();
    let fees = crate::fees::default_fee_bps("PHOENIX.SOLUSDCP").unwrap();
    for market in markets.as_array().unwrap() {
        let scale = if market["metadata"]["assetClass"].is_null() {
            0.1
        } else {
            1.0
        };
        let maker_bps = market["makerFee"].as_f64().unwrap() * 1e4;
        let taker_bps = market["takerFee"].as_f64().unwrap() * 1e4;
        assert!(
            (maker_bps - fees.maker_bps() * scale).abs() < 1e-9,
            "{market}"
        );
        assert!(
            (taker_bps - fees.taker_bps() * scale).abs() < 1e-9,
            "{market}"
        );
    }
}

/// A server answering every request with `response`, a whole HTTP/1.1
/// response; returns its origin.
async fn answer_with(response: &'static str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request).await;
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    url
}

/// A 429 from the market list is told apart from other failures, and keeps
/// its `Retry-After` as sent, so the recorder can wait as long as asked.
#[tokio::test]
async fn a_rate_limited_market_list_keeps_its_retry_after() {
    let http = reqwest::Client::new();
    let symbols = strings(&["SOL"]);
    for (header, expected) in [
        ("retry-after: 90\r\n", Some("90")),
        (
            "retry-after: Sat, 19 Dec 2026 21:00:00 GMT\r\n",
            Some("Sat, 19 Dec 2026 21:00:00 GMT"),
        ),
        ("", None),
    ] {
        let response: &'static str = Box::leak(
            format!(
                "HTTP/1.1 429 Too Many Requests\r\n{header}content-length: 4\r\nconnection: close\r\n\r\nslow"
            )
            .into_boxed_str(),
        );
        let api = answer_with(response).await;
        match fetch_definitions(&http, &api, &symbols).await {
            Err(FetchError::RateLimited {
                retry_after,
                message,
            }) => {
                assert_eq!(retry_after.as_deref(), expected);
                assert!(message.contains("429"), "{message}");
            }
            other => panic!("{other:?}"),
        }
    }
    let api = answer_with(
        "HTTP/1.1 503 Service Unavailable\r\nretry-after: 5\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
    )
    .await;
    assert!(matches!(
        fetch_definitions(&http, &api, &symbols).await,
        Err(FetchError::Failed(message)) if message.contains("503")
    ));
}

/// The live API still lists and names the first recorded markets. Run
/// with `cargo test -p monte-venues -- --ignored live_api`.
#[tokio::test]
#[ignore = "calls the live Phoenix API"]
async fn live_api_names_markets_as_before() {
    let symbols = strings(&["SOL", "BTC", "ETH", "ORCA", "kBONK"]);
    let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_API_URL, &symbols)
        .await
        .unwrap()
        .definitions;
    let names: Vec<&str> = definitions.iter().map(|d| d.symbol()).collect();
    assert_eq!(
        names,
        [
            "SOLUSDCP",
            "BTCUSDCP",
            "ETHUSDCP",
            "ORCAUSDCP",
            "KBONKUSDCP"
        ]
    );
}
