//! Check every recorded Phoenix funding hour against Phoenix's settled
//! hours.
//!
//! ```sh
//! cargo run --release -p monte-market-data --example phoenix_funding_check -- \
//!     --root "$MARKET_DATA_ROOT" [--markets SOL,BTC] \
//!     [--from 2026-12-21T00:00Z] [--to 2026-12-22T09:00Z] \
//!     [--overview saved-overview.json] [--rates | --rates-dir saved-rates/] \
//!     [--save fetched/] [--max-unknown 0.25] [--json report.json] [--include-open]
//! ```
//!
//! It reads each market's `phoenix/funding/<SYMBOL>USDCP/` segments
//! (finalized ones; `--include-open` adds a segment still being written),
//! reads the hours by the documented rule, and compares each with the point
//! of the same hour in `GET /v1/funding/overview`, fetched once (or read
//! from `--overview`). With `--rates` it also fetches each market's
//! `GET /v1/funding/{symbol}/rates`, one request a second, and compares the
//! hour's rate; `--rates-dir` reads them from `<dir>/<symbol>.json`
//! instead. `--save <dir>` keeps what was fetched (`overview.json`,
//! `rates/<symbol>.json`), so a check can be run again on the same answers.
//! A market is named to Phoenix, matched with the overview and its files
//! named by its symbol exactly as Phoenix spells it (`kBONK`, read from its
//! segments' market definition), never by its upper-case folder
//! (`KBONKUSDCP`); a rates file an older build saved as `KBONK.json` is
//! still read when no `kBONK.json` is there.
//! A 429 from Phoenix stops the run at once, with no retry.
//!
//! `--markets` takes symbols or folder names (`SOL` or `SOLUSDCP`, `kBONK`
//! or `KBONKUSDCP`); by default every market with a folder in any stream
//! (events, funding or mark) is checked, so one recorded with no funding
//! folder fails. `--from` and `--to` bound the hours compared (`--to`
//! excluded), as `2026-12-21T00:00Z`, RFC 3339 or Unix seconds.
//!
//! It prints one line per market-hour, the gaps and unnamed steps, a table
//! per market and a final `PASS` or `FAIL (n problems)`. The exit status is
//! 0 for PASS, 1 for FAIL and 2 when the check could not run. The interpretation of each
//! line is described in `phoenix::check::funding`.
//! The logic has unit tests in the library:
//! `cargo test -p monte-market-data --lib phoenix::check`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use monte_market_data::phoenix::check::archive::{Archive, Segments};
use monte_market_data::phoenix::check::funding::{
    HourRate, MarketRows, Options, check, market_dir_of, parse_overview, parse_rates, saved_answer,
};
use monte_market_data::phoenix::check::funding_report::render;
use monte_market_data::phoenix::check::parse_utc;
use monte_venues::phoenix::DEFAULT_REST_URL;

const OVERVIEW_PATH: &str = "/v1/funding/overview";
/// The least time between two requests to Phoenix.
const REQUEST_GAP: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Args {
    root: Option<PathBuf>,
    markets: Option<Vec<String>>,
    options: Options,
    overview: Option<PathBuf>,
    rates: bool,
    rates_dir: Option<PathBuf>,
    save: Option<PathBuf>,
    json: Option<PathBuf>,
    include_open: bool,
    api_url: Option<String>,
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
        match flag.as_str() {
            "--root" => args.root = Some(value()?.into()),
            "--markets" => {
                args.markets = Some(value()?.split(',').map(market_dir_of).collect());
            }
            "--from" => args.options.from = Some(parse_utc(&value()?)?),
            "--to" => args.options.to = Some(parse_utc(&value()?)?),
            "--overview" => args.overview = Some(value()?.into()),
            "--rates" => args.rates = true,
            "--rates-dir" => args.rates_dir = Some(value()?.into()),
            "--save" => args.save = Some(value()?.into()),
            "--json" => args.json = Some(value()?.into()),
            "--max-unknown" => {
                let share: f64 = value()?.parse().context("--max-unknown takes 0 to 1")?;
                if !(0.0..=1.0).contains(&share) {
                    bail!("--max-unknown takes 0 to 1, not {share}");
                }
                args.options.max_unknown = Some(share);
            }
            "--include-open" => args.include_open = true,
            "--api-url" => args.api_url = Some(value()?),
            "-h" | "--help" => {
                println!("see the comment at the top of examples/phoenix_funding_check.rs");
                std::process::exit(0);
            }
            other => bail!("unknown argument {other}"),
        }
    }
    if args.rates && args.rates_dir.is_some() {
        bail!("give --rates or --rates-dir, not both");
    }
    Ok(args)
}

/// One GET to Phoenix at a time, at least [`REQUEST_GAP`] apart.
struct Phoenix {
    http: reqwest::blocking::Client,
    api_url: String,
    last: Option<Instant>,
}

impl Phoenix {
    fn get(&mut self, path: &str) -> Result<String> {
        if let Some(last) = self.last {
            std::thread::sleep(REQUEST_GAP.saturating_sub(last.elapsed()));
        }
        self.last = Some(Instant::now());
        let url = format!("{}{path}", self.api_url.trim_end_matches('/'));
        let response = self
            .http
            .get(&url)
            .send()
            .with_context(|| format!("GET {url}"))?;
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            bail!(
                "GET {url}: 429, Phoenix is limiting requests; stopped (try later, or check from saved answers)"
            );
        }
        if !status.is_success() {
            bail!("GET {url}: HTTP {status}");
        }
        response.text().with_context(|| format!("GET {url}: body"))
    }
}

fn save(dir: &Option<PathBuf>, relative: &str, body: &str) -> Result<()> {
    if let Some(dir) = dir {
        let path = dir.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, body).with_context(|| format!("{}", path.display()))?;
    }
    Ok(())
}

fn read(path: &Path) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))
}

/// Each market's `/rates` hours, by Phoenix symbol: from `--rates-dir`,
/// fetched with `--rates`, or none.
fn rates(
    args: &Args,
    recorded: &[MarketRows],
    phoenix: &mut Phoenix,
) -> Result<BTreeMap<String, Vec<HourRate>>> {
    let mut rates: BTreeMap<String, Vec<HourRate>> = BTreeMap::new();
    for market in recorded {
        let symbol = market.symbol();
        let body = if let Some(dir) = &args.rates_dir {
            read(&saved_answer(dir, symbol, &market.market))?
        } else if args.rates {
            let body = phoenix.get(&format!("/v1/funding/{symbol}/rates"))?;
            save(&args.save, &format!("rates/{symbol}.json"), &body)?;
            body
        } else {
            continue;
        };
        let (named, hours) = parse_rates(&body).with_context(|| format!("{symbol} rates"))?;
        if named != symbol {
            bail!("the rates asked for {symbol} name {named}");
        }
        rates.insert(named, hours);
    }
    Ok(rates)
}

/// The check's result: PASS or not.
fn run() -> Result<bool> {
    let args = parse_args()?;
    let root = args
        .root
        .as_deref()
        .context("--root <MARKET_DATA_ROOT> is required")?;
    let archive = Archive::open(root)?;
    let markets = match &args.markets {
        Some(markets) => markets.clone(),
        None => archive.recorded_markets()?,
    };
    let which = if args.include_open {
        Segments::All
    } else {
        Segments::Finalized
    };
    let recorded = markets
        .iter()
        .map(|market| MarketRows::from_archive(&archive, market, which))
        .collect::<Result<Vec<_>>>()?;
    let mut phoenix = Phoenix {
        http: reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?,
        api_url: args
            .api_url
            .clone()
            .unwrap_or_else(|| DEFAULT_REST_URL.to_owned()),
        last: None,
    };
    let overview_text = match &args.overview {
        Some(path) => read(path)?,
        None => {
            let body = phoenix.get(OVERVIEW_PATH)?;
            save(&args.save, "overview.json", &body)?;
            body
        }
    };
    let overview = parse_overview(&overview_text)?;
    let rates = rates(&args, &recorded, &mut phoenix)?;
    let report = check(&recorded, &overview, &rates, &args.options);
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
            eprintln!("phoenix_funding_check: {error:#}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::sync::{Arc, Mutex};

    /// A local server answering every request with `body` as JSON; its URL
    /// and the request lines it was sent.
    fn serve(body: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                log.lock().unwrap().push(line.trim_end().to_owned());
                let mut header = String::new();
                while reader.read_line(&mut header).unwrap() > 2 {
                    header.clear();
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (url, seen)
    }

    /// kBONK's folder `KBONKUSDCP`, its one funding segment headed as the
    /// recorder heads it, with no rows.
    fn kbonk_archive(root: &Path) -> Archive {
        let schema =
            apache_avro::Schema::parse_str(include_str!("../schemas/phoenix_funding.avsc"))
                .unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        let definition = r#"{"schema_version":1,"instrument":"PHOENIX.KBONKUSDCP","venue_symbol":"kBONK","asset_id":87,"market_pubkey":"3buzmSTXNBCqkheACHT1epmxNYP3GwMKCFEZiXLwbNrk","base":"kBONK","quote":"USDC","tick_size_quote_lots":100,"base_lot_decimals":-2,"quote_lot_decimals":6,"price_tick":"0.000001","quantity_step":"100"}"#;
        for (key, value) in [
            ("stream", "funding"),
            ("symbol", "KBONKUSDCP"),
            ("venue_symbol", "kBONK"),
            ("market_definition", definition),
        ] {
            writer
                .add_user_metadata(key.to_owned(), value.as_bytes())
                .unwrap();
        }
        let dir = root.join("phoenix/funding/KBONKUSDCP/2026/12/23");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("100_200.avro"), writer.into_inner().unwrap()).unwrap();
        Archive::open(root).unwrap()
    }

    /// kBONK's rates are asked for, saved and matched as Phoenix spells it.
    #[test]
    fn kbonk_rates_go_by_its_venue_symbol() {
        let dir =
            std::env::temp_dir().join(format!("phoenix-funding-rates-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let archive = kbonk_archive(&dir.join("market_data"));
        let recorded =
            [MarketRows::from_archive(&archive, "KBONKUSDCP", Segments::Finalized).unwrap()];
        let (url, seen) = serve(r#"{"symbol":"kBONK","rates":[]}"#);
        let args = Args {
            rates: true,
            save: Some(dir.join("fetched")),
            ..Args::default()
        };
        let mut phoenix = Phoenix {
            http: reqwest::blocking::Client::new(),
            api_url: url,
            last: None,
        };
        let rates = rates(&args, &recorded, &mut phoenix).unwrap();
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            ["GET /v1/funding/kBONK/rates HTTP/1.1"]
        );
        assert_eq!(rates.keys().collect::<Vec<_>>(), ["kBONK"]);
        assert!(dir.join("fetched/rates/kBONK.json").exists());
        // Read back from what was saved.
        let args = Args {
            rates_dir: Some(dir.join("fetched/rates")),
            ..Args::default()
        };
        let again = super::rates(&args, &recorded, &mut phoenix).unwrap();
        assert_eq!(again.keys().collect::<Vec<_>>(), ["kBONK"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
