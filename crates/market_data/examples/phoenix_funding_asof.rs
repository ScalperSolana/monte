//! Write Phoenix funding hours as known at a receive time, with no row
//! received later, as CSV for research.
//!
//! ```sh
//! cargo run --release -p monte-market-data --example phoenix_funding_asof -- \
//!     --root "$MARKET_DATA_ROOT" [--markets SOL,BTC] \
//!     --from 2026-12-19T00:00Z --to 2026-12-22T23:00Z \
//!     (--final | --as-of 2026-12-21T09:00:30Z | --as-of-each-hour +90s) \
//!     [--positions positions.csv --pnl pnl.csv [--eligible constant|at-observation]] \
//!     --csv funding.csv [--json summary.json] [--label live] [--include-open]
//! ```
//!
//! It reads each market's `phoenix/funding/<SYMBOL>USDCP/` segments of the
//! live archive (finalized ones; `--include-open` adds one still being
//! written) and lists every hour from `--from` to `--to` (`--to` excluded),
//! unknown ones too, by the documented rule, as known:
//!
//! - `--final`: with every row (hindsight, for evaluation only);
//! - `--as-of <time>`: with only the rows received by that time;
//! - `--as-of-each-hour +90s`: each hour as known that long after it
//!   (`s`, `m` or `h`), the table a backtest deciding then would see.
//!
//! `funding.csv` has one row per market-hour: `instrument, hour_utc,
//! interval_start_utc, interval_seconds, status, reason,
//! step_qlots_per_blot, steps, settlement_mark, rate_num, rate_den,
//! observed_utc, knowable_utc, knowable_lag_s, revision, source, label,
//! knowledge`. With `--positions`, `pnl.csv` has one row per payment
//! charged to the span the positions file vouches for (the hours starting
//! inside it, and the hours at its edges whose steps may be received
//! inside it), kept to the hours `funding.csv` lists (`--from` to `--to`,
//! `--to` excluded). An hour of the window outside the vouched span has no
//! row and does not make the P&L incomplete. Each row is read with the
//! same knowledge as its hour in `funding.csv` (with `--as-of-each-hour`,
//! the hour as known that long after it), and the P&L printed for each
//! market is the sum of exactly those rows that are complete; `complete`
//! there means every listed row is. Positions before `--from` still give
//! the position held then:
//! `instrument, hour_utc, interval_start_utc, step_index,
//! eligible_base_lots, step, cash_quote_lots, cash_usdc, complete,
//! incomplete_reason, at_observation, knowledge`. `positions.csv` holds a line
//! `# known_from_ns=<ns> known_to_ns=<ns>`, a header line
//! `received_ns,instrument,signed_base_lots` and one line per position
//! change (`instrument` as `SOL`, `SOLUSDCP` or `PHOENIX.SOLUSDCP`).
//! `--json` writes a summary per market: hours by status and reason, the
//! lag from each hour to when its answer was knowable (p50, p95 and max
//! per status), steps, chain gaps, step rows without a settlement mark, and
//! the share of the window with a mark at most 5 s old. Rows, steps, gaps
//! and mark coverage are counted from the rows the run's knowledge reads
//! (`coverage_knowledge`: with `--as-of-each-hour`, the last hour's), so an
//! `--as-of` summary holds nothing received after its time.
//!
//! `--label` is checked against the rows' source: this tool reads the live
//! archive, so `live`. The exit status is 0 when the files are written and
//! 2 when the run could not complete. The logic has unit tests in the
//! library: `cargo test -p monte-market-data --lib phoenix::research`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use monte_market_data::phoenix::archive::{Archive, Segments, Stream};
use monte_market_data::phoenix::research::funding::{
    FundingHour, FundingReader, Knowledge, ReadOptions, Status, Window, names_of,
};
use monte_market_data::phoenix::research::mark::{MARK_MAX_AGE_NS, MarkReader};
use monte_market_data::phoenix::research::pnl::{
    EligibleRule, PositionTimeline, funding_pnl, funding_pnl_each_hour, usdc_text,
};
use serde_json::{Value, json};

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;
/// Past this many days per market, reading every prefix takes a while.
const SLOW_DAYS: i64 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum When {
    Final,
    AsOf(i64),
    EachHour(i64),
}

struct Args {
    root: PathBuf,
    markets: Option<Vec<String>>,
    from_s: i64,
    to_s: i64,
    when: When,
    positions: Option<PathBuf>,
    pnl: Option<PathBuf>,
    rule: EligibleRule,
    csv: PathBuf,
    json: Option<PathBuf>,
    label: Option<String>,
    include_open: bool,
}

/// A UTC time as Unix seconds: `2026-12-21T00:00Z`, RFC 3339 or Unix
/// seconds.
fn parse_utc(text: &str) -> Result<i64> {
    Ok(parse_utc_ns(text)?.div_euclid(NS))
}

/// A UTC time as Unix ns, to the ns given.
fn parse_utc_ns(text: &str) -> Result<i64> {
    if let Ok(seconds) = text.parse::<i64>() {
        return seconds.checked_mul(NS).context("time out of range");
    }
    if let Ok(at) = chrono::DateTime::parse_from_rfc3339(text) {
        return at.timestamp_nanos_opt().context("time out of range");
    }
    for format in ["%Y-%m-%dT%H:%MZ", "%Y-%m-%dT%H:%M:%SZ"] {
        if let Ok(at) = chrono::NaiveDateTime::parse_from_str(text, format) {
            return at
                .and_utc()
                .timestamp_nanos_opt()
                .context("time out of range");
        }
    }
    bail!("{text} is not a UTC time such as 2026-12-21T00:00Z")
}

/// `+90s`, `+20m`, `1h` as ns.
fn parse_lag(text: &str) -> Result<i64> {
    let text = text.strip_prefix('+').unwrap_or(text);
    let (number, unit) = text.split_at(text.len().saturating_sub(1));
    let number: i64 = number
        .parse()
        .with_context(|| format!("{text} is not a lag such as +90s"))?;
    let unit = match unit {
        "s" => NS,
        "m" => 60 * NS,
        "h" => 3_600 * NS,
        _ => bail!("{text}: a lag ends in s, m or h"),
    };
    number.checked_mul(unit).context("lag out of range")
}

fn parse_args() -> Result<Args> {
    let mut root = None;
    let mut markets = None;
    let (mut from_s, mut to_s) = (None, None);
    let mut when = None;
    let mut positions = None;
    let mut pnl = None;
    let mut rule = EligibleRule::default();
    let mut csv = None;
    let mut json_path = None;
    let mut label = None;
    let mut include_open = false;
    let mut given = std::env::args().skip(1);
    fn set_when(value: When, when: &mut Option<When>) -> Result<()> {
        if when.replace(value).is_some() {
            bail!("give one of --final, --as-of and --as-of-each-hour");
        }
        Ok(())
    }
    while let Some(flag) = given.next() {
        let mut value = || {
            given
                .next()
                .with_context(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--root" => root = Some(PathBuf::from(value()?)),
            "--markets" => markets = Some(value()?.split(',').map(str::to_owned).collect()),
            "--from" => from_s = Some(parse_utc(&value()?)?),
            "--to" => to_s = Some(parse_utc(&value()?)?),
            "--final" => set_when(When::Final, &mut when)?,
            "--as-of" => set_when(When::AsOf(parse_utc_ns(&value()?)?), &mut when)?,
            "--as-of-each-hour" => set_when(When::EachHour(parse_lag(&value()?)?), &mut when)?,
            "--positions" => positions = Some(PathBuf::from(value()?)),
            "--pnl" => pnl = Some(PathBuf::from(value()?)),
            "--eligible" => {
                rule = match value()?.as_str() {
                    "constant" => EligibleRule::ConstantOverSettlementWindow,
                    "at-observation" => EligibleRule::AtObservation,
                    other => bail!("--eligible takes constant or at-observation, not {other}"),
                }
            }
            "--csv" => csv = Some(PathBuf::from(value()?)),
            "--json" => json_path = Some(PathBuf::from(value()?)),
            "--label" => label = Some(value()?),
            "--include-open" => include_open = true,
            "-h" | "--help" => {
                println!("see the comment at the top of examples/phoenix_funding_asof.rs");
                std::process::exit(0);
            }
            other => bail!("unknown argument {other}"),
        }
    }
    if positions.is_some() != pnl.is_some() {
        bail!("give --positions and --pnl together");
    }
    let (from_s, to_s) = (
        from_s.context("--from is required")?,
        to_s.context("--to is required")?,
    );
    if to_s <= from_s {
        bail!("--to must come after --from");
    }
    Ok(Args {
        root: root.context("--root <MARKET_DATA_ROOT> is required")?,
        markets,
        from_s,
        to_s,
        when: when.context("give one of --final, --as-of and --as-of-each-hour")?,
        positions,
        pnl,
        rule,
        csv: csv.context("--csv is required")?,
        json: json_path,
        label,
        include_open,
    })
}

/// Unix ns as `2026-12-21T09:00:02.095070879Z`.
fn show_ns(ns: i64) -> String {
    chrono::DateTime::from_timestamp(ns.div_euclid(NS), ns.rem_euclid(NS) as u32)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string())
        .unwrap_or_else(|| ns.to_string())
}

fn show_s(seconds: i64) -> String {
    chrono::DateTime::from_timestamp(seconds, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| seconds.to_string())
}

/// A CSV field: quoted when it holds a comma or a quote.
fn field(text: &str) -> String {
    if text.contains([',', '"', '\n']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_owned()
    }
}

fn reason(status: &Status) -> &'static str {
    match status {
        Status::Unknown(reason) => reason.name(),
        _ => "",
    }
}

fn knowledge_text(knowledge: Knowledge) -> String {
    match knowledge {
        Knowledge::Final => "final".to_owned(),
        Knowledge::AsOf(t) => format!("as_of:{}", show_ns(t)),
    }
}

/// Seconds from the hour to when its answer was knowable.
fn lag_s(hour: &FundingHour) -> Option<f64> {
    hour.knowable_ns
        .map(|ns| (ns - hour.interval_start_s * NS) as f64 / NS as f64)
}

fn funding_line(hour: &FundingHour, knowledge: Knowledge, label: &str) -> String {
    let steps: Vec<String> = hour
        .steps
        .iter()
        .map(|step| step.step.to_string())
        .collect();
    let opt = |value: Option<String>| value.unwrap_or_default();
    [
        hour.instrument.clone(),
        show_s(hour.hour_s),
        show_s(hour.interval_start_s),
        opt(hour.interval_seconds.map(|seconds| seconds.to_string())),
        hour.status.name().to_owned(),
        reason(&hour.status).to_owned(),
        opt(hour
            .step_quote_lots_per_base_lot
            .map(|step| step.to_string())),
        steps.join(" "),
        opt(hour.settlement_mark.as_ref().map(|mark| mark.text.clone())),
        opt(hour.rate.map(|rate| rate.numerator.to_string())),
        opt(hour.rate.map(|rate| rate.denominator.to_string())),
        opt(hour.observed_ns.map(show_ns)),
        opt(hour.knowable_ns.map(show_ns)),
        opt(lag_s(hour).map(|lag| format!("{lag:.3}"))),
        hour.revision.to_string(),
        hour.source.name().to_owned(),
        label.to_owned(),
        knowledge_text(knowledge),
    ]
    .iter()
    .map(|text| field(text))
    .collect::<Vec<_>>()
    .join(",")
}

const FUNDING_HEADER: &str = "instrument,hour_utc,interval_start_utc,interval_seconds,status,reason,step_qlots_per_blot,steps,settlement_mark,rate_num,rate_den,observed_utc,knowable_utc,knowable_lag_s,revision,source,label,knowledge";
const PNL_HEADER: &str = "instrument,hour_utc,interval_start_utc,step_index,eligible_base_lots,step,cash_quote_lots,cash_usdc,complete,incomplete_reason,at_observation,knowledge";

/// The positions file: each market's timeline, by instrument.
fn read_positions(path: &Path) -> Result<BTreeMap<String, PositionTimeline>> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    let mut known = None;
    let mut by_market: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();
    for (at, line) in text.lines().enumerate() {
        let line = line.trim();
        if let Some(comment) = line.strip_prefix('#') {
            let mut from = None;
            let mut to = None;
            for part in comment.split_whitespace() {
                if let Some(value) = part.strip_prefix("known_from_ns=") {
                    from = Some(value.parse::<i64>()?);
                } else if let Some(value) = part.strip_prefix("known_to_ns=") {
                    to = Some(value.parse::<i64>()?);
                }
            }
            if let (Some(from), Some(to)) = (from, to) {
                known = Some((from, to));
            }
            continue;
        }
        if line.is_empty() || line.starts_with("received_ns") {
            continue;
        }
        let parts: Vec<&str> = line.split(',').map(str::trim).collect();
        let [received, market, lots] = parts.as_slice() else {
            bail!(
                "{}:{}: expected received_ns,instrument,signed_base_lots",
                path.display(),
                at + 1
            );
        };
        let row = (
            received
                .parse()
                .with_context(|| format!("{}:{}: received_ns", path.display(), at + 1))?,
            lots.parse()
                .with_context(|| format!("{}:{}: signed_base_lots", path.display(), at + 1))?,
        );
        by_market.entry(names_of(market).0).or_default().push(row);
    }
    let (known_from_ns, known_to_ns) = known.with_context(|| {
        format!(
            "{}: no line # known_from_ns=<ns> known_to_ns=<ns>",
            path.display()
        )
    })?;
    Ok(by_market
        .into_iter()
        .map(|(market, mut changes)| {
            changes.sort_by_key(|(at, _)| *at);
            (
                market,
                PositionTimeline {
                    changes,
                    known_from_ns,
                    known_to_ns,
                },
            )
        })
        .collect())
}

/// p50, p95 and max of `values`, by nearest rank.
fn percentiles(values: &mut [f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_by(f64::total_cmp);
    let rank = |share: f64| {
        values[((share * values.len() as f64).ceil() as usize).clamp(1, values.len()) - 1]
    };
    json!({"p50": rank(0.5), "p95": rank(0.95), "max": values[values.len() - 1], "count": values.len()})
}

fn summary(
    reader: &FundingReader,
    knowledge: Knowledge,
    hours: &[FundingHour],
    mark_share: Option<f64>,
) -> Value {
    let mut by_status: BTreeMap<String, usize> = BTreeMap::new();
    let mut lags: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for hour in hours {
        let key = match &hour.status {
            Status::Unknown(reason) => format!("unknown:{}", reason.name()),
            other => other.name().to_owned(),
        };
        *by_status.entry(key).or_default() += 1;
        if let Some(lag) = lag_s(hour) {
            lags.entry(hour.status.name().to_owned())
                .or_default()
                .push(lag);
        }
    }
    let known = hours.iter().filter(|hour| hour.status.known()).count();
    let coverage = reader.coverage_at(knowledge);
    let rows = reader.rows_at(knowledge);
    let steps = rows
        .iter()
        .filter(|row| row.step.is_some() && row.previous.is_some())
        .count();
    let without_mark = rows
        .iter()
        .filter(|row| {
            row.step.is_some()
                && row.previous.is_some()
                && row.settlement_mark_price_ticks.is_none()
        })
        .count();
    json!({
        "instrument": reader.instrument(),
        "label": reader.source().label(),
        "rows": rows.len(),
        "coverage_knowledge": knowledge_text(knowledge),
        "received": rows.first().zip(rows.last()).map(|(first, last)| json!([show_ns(first.received_ns), show_ns(last.received_ns)])),
        "hours": hours.len(),
        "known_hours": known,
        "known_share": if hours.is_empty() { Value::Null } else { json!(known as f64 / hours.len() as f64) },
        "unknown_hours": hours.iter().filter(|hour| matches!(hour.status, Status::Unknown(_))).map(|hour| show_s(hour.hour_s)).collect::<Vec<_>>(),
        "by_status": by_status,
        "knowable_lag_s": lags.into_iter().map(|(status, mut values)| (status, percentiles(&mut values))).collect::<BTreeMap<_, _>>(),
        "step_rows": steps,
        "step_rows_without_settlement_mark": without_mark,
        "chain_gaps": coverage.gaps.iter().map(|gap| json!({"from": gap.from, "to": gap.to, "total": gap.total, "hours": gap.intervals.iter().map(|start| show_s(*start)).collect::<Vec<_>>()})).collect::<Vec<_>>(),
        "unnamed_steps": coverage.unnamed,
        "socket_runs": coverage.runs.len(),
        "mark_fresh_share_5s": mark_share,
    })
}

/// One market's `pnl.csv` lines and the P&L line printed for it, from
/// the payments of `positions` as the run's knowledge reads them, of the
/// hours in `window` only (those `funding.csv` lists); an hour outside the
/// span `positions` vouches for has no payment. The positions before the
/// window still give the position held at its start.
fn pnl_export(
    reader: &FundingReader,
    when: When,
    positions: &PositionTimeline,
    rule: EligibleRule,
    window: Window,
) -> (Vec<String>, String) {
    let report = match when {
        When::Final => funding_pnl(reader, Knowledge::Final, positions, rule),
        When::AsOf(t) => funding_pnl(reader, Knowledge::AsOf(t), positions, rule),
        When::EachHour(lag) => funding_pnl_each_hour(reader, lag, positions, rule),
    }
    .within(window);
    let mut lines = Vec::with_capacity(report.payments.len());
    for payment in &report.payments {
        let knowledge = match when {
            When::Final => Knowledge::Final,
            When::AsOf(t) => Knowledge::AsOf(t),
            When::EachHour(lag) => Knowledge::AsOf(payment.hour_s * NS + lag),
        };
        let opt = |value: Option<String>| value.unwrap_or_default();
        let line = [
            payment.instrument.clone(),
            show_s(payment.hour_s),
            show_s(payment.interval_start_s),
            payment.step_index.to_string(),
            opt(payment.eligible_base_lots.map(|lots| lots.to_string())),
            opt(payment.step.map(|step| step.to_string())),
            opt(payment.cash_quote_lots.map(|cash| cash.to_string())),
            opt(payment.cash_usdc.clone()),
            (payment.incomplete.is_none() && payment.cash_quote_lots.is_some()).to_string(),
            opt(payment.incomplete.as_ref().map(|why| why.name())),
            payment.at_observation.to_string(),
            knowledge_text(knowledge),
        ];
        lines.push(
            line.iter()
                .map(|text| field(text))
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    let total = format!(
        "{}: P&L {} USDC from known payments, {}",
        reader.instrument(),
        usdc_text(report.known_quote_lots),
        if report.complete {
            "complete".to_owned()
        } else {
            format!("INCOMPLETE ({} hours)", report.incomplete_hours.len())
        }
    );
    (lines, total)
}

fn run() -> Result<()> {
    let args = parse_args()?;
    if let Some(label) = &args.label {
        if label != "live" {
            bail!("--label {label}: this tool reads the live archive, whose label is live");
        }
    }
    let archive = Archive::open(&args.root)?;
    let markets = match &args.markets {
        Some(markets) => markets.iter().map(|market| names_of(market).1).collect(),
        None => archive.markets(Stream::Funding)?,
    };
    if markets.is_empty() {
        bail!("no market to read");
    }
    let options = ReadOptions {
        segments: if args.include_open {
            Segments::All
        } else {
            Segments::Finalized
        },
    };
    let positions = match &args.positions {
        Some(path) => Some(read_positions(path)?),
        None => None,
    };
    let window = Window {
        from_s: Some(args.from_s),
        to_s: Some(args.to_s),
    };
    let mut funding_csv = format!("{FUNDING_HEADER}\n");
    let mut pnl_csv = format!("{PNL_HEADER}\n");
    let mut summaries = Vec::new();
    for market in &markets {
        let reader = FundingReader::open(&args.root, market, options)?;
        if let Some((first, last)) = reader.span() {
            if (last - first) / NS > SLOW_DAYS * 86_400 {
                eprintln!(
                    "{market}: more than {SLOW_DAYS} days of rows; reading every prefix may take a while"
                );
            }
        }
        let label = reader.source().label();
        let hours: Vec<(FundingHour, Knowledge)> = match args.when {
            When::Final => {
                let view = reader.view(Knowledge::Final, window);
                view.hours
                    .into_iter()
                    .map(|hour| (hour, Knowledge::Final))
                    .collect()
            }
            When::AsOf(t) => {
                let view = reader.view(Knowledge::AsOf(t), window);
                view.hours
                    .into_iter()
                    .map(|hour| (hour, Knowledge::AsOf(t)))
                    .collect()
            }
            When::EachHour(lag) => {
                let mut hour = args.from_s.div_euclid(HOUR) * HOUR;
                if hour < args.from_s {
                    hour += HOUR;
                }
                let mut out = Vec::new();
                while hour < args.to_s {
                    let knowledge = Knowledge::AsOf(hour * NS + lag);
                    out.push((reader.hour(hour, knowledge), knowledge));
                    hour += HOUR;
                }
                out
            }
        };
        for (hour, knowledge) in &hours {
            writeln!(funding_csv, "{}", funding_line(hour, *knowledge, label))?;
        }
        if let Some(positions) = positions
            .as_ref()
            .and_then(|all| all.get(reader.instrument()))
        {
            let (lines, total) = pnl_export(&reader, args.when, positions, args.rule, window);
            for line in lines {
                writeln!(pnl_csv, "{line}")?;
            }
            eprintln!("{total}");
        }
        // What the summary counts from: the run's knowledge, or with one
        // per hour the last hour's.
        let known = match args.when {
            When::Final => Knowledge::Final,
            When::AsOf(t) => Knowledge::AsOf(t),
            When::EachHour(_) => hours
                .last()
                .map_or(Knowledge::AsOf(args.from_s * NS), |(_, knowledge)| {
                    *knowledge
                }),
        };
        let mark_to_ns = match known {
            Knowledge::Final => args.to_s * NS,
            Knowledge::AsOf(t) => (args.to_s * NS).min(t.saturating_add(1)),
        };
        let mark_share = match MarkReader::open(&args.root, market, options) {
            Ok(marks) => Some(marks.fresh_share(args.from_s * NS, mark_to_ns, MARK_MAX_AGE_NS)),
            Err(error) => {
                eprintln!("{market}: no mark coverage: {error:#}");
                None
            }
        };
        let only: Vec<FundingHour> = hours.into_iter().map(|(hour, _)| hour).collect();
        summaries.push(summary(&reader, known, &only, mark_share));
    }
    std::fs::write(&args.csv, funding_csv)
        .with_context(|| format!("cannot write {}", args.csv.display()))?;
    if let Some(path) = &args.pnl {
        std::fs::write(path, pnl_csv)
            .with_context(|| format!("cannot write {}", path.display()))?;
    }
    if let Some(path) = &args.json {
        let body = json!({
            "root": args.root.display().to_string(),
            "from": show_s(args.from_s),
            "to": show_s(args.to_s),
            "knowledge": match args.when {
                When::Final => "final".to_owned(),
                When::AsOf(t) => format!("as_of:{}", show_ns(t)),
                When::EachHour(lag) => format!("each_hour_plus_{}s", lag as f64 / NS as f64),
            },
            "markets": summaries,
        });
        std::fs::write(path, serde_json::to_string_pretty(&body)?)
            .with_context(|| format!("cannot write {}", path.display()))?;
    }
    eprintln!("wrote {} for {} markets", args.csv.display(), markets.len());
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_market_data::phoenix::check::{HourRow, RowKind};
    use monte_market_data::phoenix::research::source::Source;

    /// 17 December 2026 00:00 UTC.
    const START: i64 = 1_797_465_600;
    const DAY: i64 = 86_400;
    /// The hour, counted from `START`, whose payment a restart hid.
    const HIDDEN: i64 = 30;

    fn row(kind: RowKind, received_ns: i64, counter: i64) -> HourRow {
        HourRow {
            kind,
            received_ns,
            slot: Some(400_000_000 + received_ns / NS),
            symbol: "SOL".to_owned(),
            counter,
            previous: None,
            step: None,
            funding_start_interval: None,
            chain_continues: None,
            funding_interval_seconds: None,
            settlement_mark_price: None,
            settlement_mark_price_ticks: None,
            tick_size: 1,
            base_lots_decimals: 2,
        }
    }

    /// Three days of SOL funding from `START`: a step 2 s after every hour
    /// (+7 on even hours, -3 on odd ones) named by an anchor 5 s after it,
    /// except hour [`HIDDEN`], whose payment came while the recorder
    /// restarted (its first frame after is a seed at a new counter).
    fn three_days() -> FundingReader {
        let mut seed = row(RowKind::SegmentSeed, START * NS + NS / 2, 1_000);
        seed.chain_continues = Some(false);
        let mut rows = vec![seed];
        let mut counter = 1_000;
        for hour in 0..72 {
            let at = (START + hour * HOUR) * NS;
            let step = if hour % 2 == 0 { 7 } else { -3 };
            if hour == HIDDEN {
                let mut seed = row(RowKind::SegmentSeed, at + NS, counter + step);
                seed.chain_continues = Some(false);
                rows.push(seed);
            } else {
                let mut row = row(RowKind::CumulativeStep, at + 2 * NS, counter + step);
                row.previous = Some(counter);
                row.step = Some(step);
                row.chain_continues = Some(true);
                rows.push(row);
            }
            counter += step;
            let mut anchor = row(RowKind::IntervalAnchor, at + 5 * NS, counter);
            anchor.funding_start_interval = Some(START + hour * HOUR);
            anchor.funding_interval_seconds = Some(3_600);
            rows.push(anchor);
        }
        FundingReader::from_rows("SOL", rows, Source::Synthetic).unwrap()
    }

    /// A long of 10 lots opened five days before `START`, in a positions
    /// file vouching for a month.
    fn month_long() -> PositionTimeline {
        PositionTimeline {
            changes: vec![((START - 5 * DAY) * NS, 10)],
            known_from_ns: (START - 10 * DAY) * NS,
            known_to_ns: (START + 20 * DAY) * NS,
        }
    }

    fn columns(line: &str) -> Vec<&str> {
        line.split(',').collect()
    }

    /// A one-day export from a month of positions: `pnl.csv` holds the
    /// payments of exactly the hours `funding.csv` lists (`--from` included,
    /// `--to` excluded), each charged to the long opened before the window,
    /// the hidden hour flagged incomplete, and the printed total is the sum
    /// of the complete rows.
    #[test]
    fn the_pnl_export_keeps_to_the_requested_hours() {
        let reader = three_days();
        let (from_s, to_s) = (START + DAY, START + 2 * DAY);
        let window = Window {
            from_s: Some(from_s),
            to_s: Some(to_s),
        };
        for when in [When::Final, When::EachHour(90 * NS)] {
            let (lines, total) = pnl_export(
                &reader,
                when,
                &month_long(),
                EligibleRule::default(),
                window,
            );
            let listed: Vec<String> = reader
                .view(Knowledge::Final, window)
                .hours
                .iter()
                .map(|hour| show_s(hour.hour_s))
                .collect();
            assert_eq!(listed.len(), 24);
            let hours: Vec<String> = lines
                .iter()
                .map(|line| columns(line)[1].to_owned())
                .collect();
            assert_eq!(hours, listed, "{when:?}");
            assert_eq!(hours[0], show_s(from_s));
            assert!(!hours.contains(&show_s(to_s)));
            let mut sum = 0_i128;
            for line in &lines {
                let fields = columns(line);
                if fields[1] == show_s(START + HIDDEN * HOUR) {
                    assert_eq!((fields[8], fields[9]), ("false", "settlement:inside_gap"));
                    continue;
                }
                assert_eq!((fields[4], fields[8]), ("10", "true"), "{line}");
                sum += fields[6].parse::<i128>().unwrap();
            }
            // 12 hours of +7 (one of them hidden) and 12 of -3, paid by a
            // long of 10.
            assert_eq!(sum, -10 * (11 * 7 - 12 * 3));
            assert_eq!(
                total,
                format!(
                    "PHOENIX.SOLUSDCP: P&L {} USDC from known payments, INCOMPLETE (1 hours)",
                    usdc_text(sum)
                )
            );
        }
    }

    #[test]
    fn fixed_as_of_excludes_later_payments_from_rows_and_total() {
        let start = START + DAY;
        // Just before the second payment. The position predates both hours.
        let cutoff = (start + HOUR + 1) * NS;
        let (lines, total) = pnl_export(
            &three_days(),
            When::AsOf(cutoff),
            &month_long(),
            EligibleRule::default(),
            Window {
                from_s: Some(start),
                to_s: Some(start + 2 * HOUR),
            },
        );
        assert_eq!(lines.len(), 2);
        let first = columns(&lines[0]);
        let second = columns(&lines[1]);
        assert_eq!(first[1], show_s(start));
        assert_eq!((first[4], first[6], first[8]), ("10", "-70", "true"));
        assert_eq!(second[1], show_s(start + HOUR));
        assert_eq!((second[6], second[8]), ("", "false"));
        for row in [first, second] {
            assert_eq!(row[11], knowledge_text(Knowledge::AsOf(cutoff)));
        }
        assert_eq!(
            total,
            "PHOENIX.SOLUSDCP: P&L -0.000070 USDC from known payments, INCOMPLETE (1 hours)"
        );
    }

    /// A window with no hour in it exports no payment and prints a zero.
    #[test]
    fn an_empty_window_exports_nothing() {
        let reader = three_days();
        let window = Window {
            from_s: Some(START + DAY + 1_800),
            to_s: Some(START + DAY + 2_700),
        };
        assert!(reader.view(Knowledge::Final, window).hours.is_empty());
        let (lines, total) = pnl_export(
            &reader,
            When::Final,
            &month_long(),
            EligibleRule::default(),
            window,
        );
        assert!(lines.is_empty(), "{lines:?}");
        assert_eq!(
            total,
            "PHOENIX.SOLUSDCP: P&L 0.000000 USDC from known payments, complete"
        );
    }
}
