//! Check an explicit UTC hour against a saved Phoenix 1h candles array.
//! Use the exact venue symbol, including case, for example kBONK.
use anyhow::{Context, Result, ensure};
use monte_market_data::phoenix::check::{archive::Archive, hourly, parse_utc};
use std::path::Path;

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [root, symbol, utc, file] = args.as_slice() else {
        anyhow::bail!(
            "usage: phoenix_hourly_reconcile <market_data_root> <symbol> <hour UTC> <candles.json>"
        );
    };
    let time = parse_utc(utc)?.checked_mul(1000).context("invalid hour")?;
    let candles = hourly::parse_candles(&std::fs::read_to_string(file)?)?;
    let mut matching = candles.iter().filter(|c| c.time == time);
    let candle = matching
        .next()
        .context("candle missing for requested hour")?;
    ensure!(
        matching.next().is_none(),
        "duplicate candle for requested hour"
    );
    let count = hourly::reconcile(&Archive::open(Path::new(root))?, symbol, candle)?;
    println!(
        "{symbol} {utc} matched volume and notional for {count} taker orders ({} venue fills)",
        candle.trade_count
    );
    Ok(())
}
