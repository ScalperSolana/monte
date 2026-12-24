//! Place each archived Phoenix trade against the book images around it.
//!
//! ```sh
//! cargo run --release -p monte-market-data --example phoenix_trade_alignment -- \
//!     /path/to/market_data [window_start_ns window_end_ns] \
//!     [--from 2026-12-21T00:00Z] [--to 2026-12-22T00:00Z] \
//!     [--markets SOL,BTC] [--csv ordering.csv]
//! ```
//!
//! Reads each market's finalized events segments under
//! `<market_data_root>/phoenix/events`, run by run (a hole between segments
//! ends a run), the rows received in the window in the order they were
//! received, and prints per market and for all markets (see
//! `monte_market_data::phoenix::check::ordering`):
//!
//! - **Lead and lag:** for each trade, the first image received at or past
//!   its `(slot, slotIndex)`, after the trade (`trade_first`) or before it
//!   (`book_first`), as ms percentiles; trades with an image at exactly
//!   their key (`same_key`), whose image came in the same read
//!   (`same_read`), and with no image at or past them in their run
//!   (`never_shown`).
//! - **Side against the book:** at or through the taker's touch of the image
//!   just before in slot order, between it and the image just after,
//!   unexplained (each listed), or unplaced (no image on one side).
//! - **Trades undone by an older image:** the next image received after the
//!   trade is older than it, so the whole-book image puts the traded size
//!   back until an image at or past the trade arrives: how many (and how
//!   many by an image repeating the key before it), how long the trade
//!   showed first, how long the undo lasted, and the share of the time and
//!   of one-second clock samples inside an undo.
//!
//! `--markets` takes symbols or folder names. `--csv` also writes one row
//! per market and one for all of them. Rows the recorder made itself
//! (slot 0) and rows without a `slotIndex` have no place in slot order.

use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use monte_market_data::phoenix::check::archive::{Archive, Stream};
use monte_market_data::phoenix::check::ordering::{CSV_HEADER, Ordering, SECOND_NS, csv_row, line};
use monte_market_data::phoenix::check::ordering_read::read_runs;
use monte_market_data::phoenix::check::parse_utc;

use monte_market_data::phoenix::check::funding::market_dir_of;

fn nanos(text: &str) -> Result<i64> {
    parse_utc(text)?
        .checked_mul(SECOND_NS)
        .context("time out of range")
}

fn main() -> Result<()> {
    let mut positional = Vec::new();
    let (mut from, mut to) = (i64::MIN, i64::MAX);
    let mut markets: Option<Vec<String>> = None;
    let mut csv: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().with_context(|| format!("{arg} takes a value"));
        match arg.as_str() {
            "--from" => from = nanos(&value()?)?,
            "--to" => to = nanos(&value()?)?,
            "--markets" => {
                markets = Some(
                    value()?
                        .split(',')
                        .map(|s| market_dir_of(&s.trim().to_ascii_uppercase()))
                        .collect(),
                )
            }
            "--csv" => csv = Some(PathBuf::from(value()?)),
            flag if flag.starts_with("--") => bail!("unknown option {flag}"),
            _ => positional.push(arg),
        }
    }
    let root = match positional.as_slice() {
        [root] => PathBuf::from(root),
        [root, start, end] => {
            (from, to) = (start.parse()?, end.parse()?);
            PathBuf::from(root)
        }
        _ => bail!(
            "usage: phoenix_trade_alignment <market_data_root> [window_start_ns window_end_ns] \
             [--from UTC] [--to UTC] [--markets SOL,BTC] [--csv path]"
        ),
    };
    anyhow::ensure!(from < to, "the window must have positive duration");
    let archive = Archive::open(&root)?;
    let markets = match markets {
        Some(markets) => markets,
        None => archive.markets(Stream::Events)?,
    };
    anyhow::ensure!(!markets.is_empty(), "no Phoenix markets");
    let mut rows = format!("{CSV_HEADER}\n");
    let mut total = Ordering::default();
    for market in &markets {
        let runs = read_runs(&archive, market, (from, to))?;
        anyhow::ensure!(!runs.is_empty(), "{market} has no events in the window");
        let ordering = Ordering::measure(market, &runs);
        println!("{}", line(market, &ordering));
        for unexplained in &ordering.unexplained_lines {
            println!("  {unexplained}");
        }
        let _ = writeln!(rows, "{}", csv_row(market, &ordering));
        total.add(ordering);
    }
    anyhow::ensure!(total.trades > 0, "no trades in the window");
    println!("\n{}", line("ALL", &total));
    let _ = writeln!(rows, "{}", csv_row("ALL", &total));
    if let Some(path) = csv {
        std::fs::write(&path, rows).with_context(|| path.display().to_string())?;
    }
    Ok(())
}
