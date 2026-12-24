//! Check a recorded Phoenix mark stream, and its `midPrice` against the
//! book stream.
//!
//! ```sh
//! cargo run --release -p monte-market-data --example phoenix_mark_check -- \
//!     --root "$MARKET_DATA_ROOT" [--markets SOL,BTC] \
//!     [--from 2026-12-21T18:15Z] [--to 2026-12-22T08:00Z] \
//!     [--max-unrecorded-seconds 60] \
//!     [--json report.json] [--include-open]
//! ```
//!
//! It reads each market's `phoenix/mark/<SYMBOL>USDCP/` segments that touch
//! the window (finalized ones; `--include-open` adds a segment still being
//! written), checks every row read, and compares the `midPrice` of each row
//! received inside the window with the images of the market's
//! `phoenix/events/` segments. It asks Phoenix nothing. Each row must name
//! the market exactly as its segment's market definition spells it
//! (`kBONK`), not as its upper-case folder (`KBONKUSDCP`).
//!
//! `--markets` takes symbols or folder names (`SOL` or `SOLUSDCP`, `kBONK`
//! or `KBONKUSDCP`); by default every market folder of either stream is
//! checked. `--from` and `--to` bound the rows compared by receive time
//! (`--to` excluded), as `2026-12-21T18:15Z`, RFC 3339 or Unix seconds; pin
//! `--to` while the recorder (or a copy) still writes. With both bounds,
//! `--max-unrecorded-seconds` fails a market for which more of the window
//! than that is not covered by both its mark and its events segments (a
//! recording that started late, stopped early, or lost files).
//!
//! It prints a block per market (rows, classes, the longest run of
//! differing rows, up to 10 examples per class, problems) and a final
//! `PASS` or `FAIL (n problems)`. The exit status is 0 for PASS, 1 for FAIL
//! and 2 when the check could not run. What each line means is in
//! `docs/venues/market-data/phoenix.md` (Mark price). The
//! logic has unit tests in the library:
//! `cargo test -p monte-market-data --lib phoenix::check`.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use monte_market_data::phoenix::check::archive::{Archive, Segments};
use monte_market_data::phoenix::check::funding::market_dir_of;
use monte_market_data::phoenix::check::mark::{Options, check_market, report_of};
use monte_market_data::phoenix::check::mark_read::for_each_market;
use monte_market_data::phoenix::check::mark_report::render;
use monte_market_data::phoenix::check::parse_utc;

const NS: i64 = 1_000_000_000;

#[derive(Default)]
struct Args {
    root: Option<PathBuf>,
    markets: Option<Vec<String>>,
    options: Options,
    json: Option<PathBuf>,
    include_open: bool,
}

fn parse_args() -> Result<Args> {
    let mut args = Args::default();
    let mut given = std::env::args().skip(1);
    while let Some(flag) = given.next() {
        let mut value = || {
            given
                .next()
                .with_context(|| format!("{flag} needs a value"))
        };
        let nanos = |seconds: i64| seconds.checked_mul(NS).context("time out of range");
        match flag.as_str() {
            "--root" => args.root = Some(value()?.into()),
            "--markets" => {
                args.markets = Some(value()?.split(',').map(market_dir_of).collect());
            }
            "--from" => args.options.from_ns = Some(nanos(parse_utc(&value()?)?)?),
            "--to" => args.options.to_ns = Some(nanos(parse_utc(&value()?)?)?),
            "--max-unrecorded-seconds" => {
                args.options.max_unrecorded_ns = Some(nanos(
                    value()?.parse().context("--max-unrecorded-seconds")?,
                )?);
            }
            "--json" => args.json = Some(value()?.into()),
            "--include-open" => args.include_open = true,
            "-h" | "--help" => {
                println!("see the comment at the top of examples/phoenix_mark_check.rs");
                std::process::exit(0);
            }
            other => bail!("unknown argument {other}"),
        }
    }
    let bounds = args.options.from_ns.zip(args.options.to_ns);
    if bounds.is_some_and(|(start, stop)| start >= stop) {
        bail!("--to must follow --from");
    }
    if let Some(limit) = args.options.max_unrecorded_ns {
        if bounds.is_none() || limit < 0 {
            bail!("--max-unrecorded-seconds requires both time bounds and a nonnegative limit");
        }
    }
    Ok(args)
}

/// The check's result: PASS or not.
fn run() -> Result<bool> {
    let args = parse_args()?;
    let root = args
        .root
        .as_deref()
        .context("--root <MARKET_DATA_ROOT> is required")?;
    let archive = Archive::open(root)?;
    let which = if args.include_open {
        Segments::All
    } else {
        Segments::Finalized
    };
    let options = args.options;
    let markets = for_each_market(
        &archive,
        args.markets.as_deref(),
        which,
        &options,
        |input| check_market(&input, &options),
    )?;
    let report = report_of(markets);
    print!("{}", render(&report));
    if let Some(path) = &args.json {
        std::fs::write(path, serde_json::to_string_pretty(&report)?)
            .with_context(|| format!("{}", path.display()))?;
    }
    Ok(report.passed())
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(error) => {
            eprintln!("phoenix_mark_check: {error:#}");
            ExitCode::from(2)
        }
    }
}
