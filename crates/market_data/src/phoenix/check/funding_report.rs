//! The funding check's report as text: a line per market-hour, the gaps and
//! unnamed steps, a table per market, the problems and a final PASS or
//! FAIL.

use super::funding::{
    Agreement, Compared, HourLine, MarketReport, Outcome, Reading, Report, UnknownReason, show_hour,
};
use std::fmt::Write;

fn show_time(ns: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(ns)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

fn signed(step: i64) -> String {
    if step >= 0 {
        format!("+{step}")
    } else {
        step.to_string()
    }
}

fn reading(line: &HourLine) -> String {
    match &line.reading {
        Reading::Observed { steps } => {
            let steps: Vec<String> = steps.iter().map(|step| signed(*step)).collect();
            format!(
                "observed {} = {} USDC/coin",
                steps.join(" "),
                line.recorded.as_deref().unwrap_or("?")
            )
        }
        Reading::ConfirmedZero => "zero".to_owned(),
        Reading::Unknown { reason } => format!(
            "unknown ({})",
            match reason {
                UnknownReason::InsideGap => "inside a gap",
                UnknownReason::UnnamedStep => "may hold a step no anchor names",
                UnknownReason::NotNamed => "no anchor named it",
                UnknownReason::NoJoinedRowsAcross => "no joined socket rows across it",
                UnknownReason::NotRecorded => "not recorded: outside the rows' span",
            }
        ),
        Reading::Unsupported => "unsupported (not an hourly interval)".to_owned(),
    }
}

fn compared(name: &str, compared: &Compared, unit: &str) -> String {
    let recorded = compared.recorded.as_deref().unwrap_or("-");
    let phoenix = compared.phoenix.as_deref().unwrap_or("-");
    match compared.agreement {
        Agreement::Equal => format!("{name} {recorded}{unit} = {phoenix}{unit}"),
        Agreement::Differs => format!("{name} {recorded}{unit} differs from {phoenix}{unit}"),
        Agreement::NoRecordedMark => format!("{name} not recorded"),
        Agreement::NoPoint => format!("{name} {recorded}{unit}, Phoenix gave none"),
    }
}

fn outcome(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Ok => "OK",
        Outcome::AmountDiffers => "FAIL (amount differs)",
        Outcome::FalseZero => "FAIL (false zero)",
        Outcome::MissingFromOverview => "FAIL (missing from the overview)",
        Outcome::BeforeOverview => "not compared (before the overview's first hour)",
        Outcome::AfterOverview => "not compared (after the overview's last hour)",
        Outcome::NotCompared => "not compared",
    }
}

/// One market-hour as a line, such as
/// `2026-12-22T06:00Z SOL observed +7 = 0.0007 USDC/coin | overview
/// 0.000700000000 | mark 56.78 = 56.780000000000 | OK`.
pub fn hour_line(symbol: &str, line: &HourLine) -> String {
    let mut text = format!("{} {symbol} {}", show_hour(line.hour), reading(line));
    match &line.overview {
        Some(amount) => {
            let _ = write!(text, " | overview {amount}");
        }
        None => text.push_str(" | no overview point"),
    }
    if let Some(mark) = &line.mark {
        let _ = write!(text, " | {}", compared("mark", mark, ""));
    }
    if let Some(rate) = &line.rate {
        let _ = write!(text, " | {}", compared("rate", rate, "%"));
    }
    let _ = write!(text, " | {}", outcome(line.outcome));
    for warning in &line.warnings {
        let _ = write!(text, " | WARN {warning}");
    }
    text
}

const COLUMNS: [&str; 15] = [
    "market",
    "hours",
    "compared",
    "observed OK",
    "zero OK",
    "differs",
    "false zero",
    "missing",
    "unknown gap/unnamed/not named/no rows/not recorded",
    "unsupported",
    "before/after overview",
    "several steps",
    "mark =/differs/none",
    "rate =/differs/none",
    "result",
];

fn table_row(market: &MarketReport) -> [String; 15] {
    let counts = &market.counts;
    [
        market.symbol.clone(),
        counts.hours.to_string(),
        counts.compared.to_string(),
        counts.observed_ok.to_string(),
        counts.zero_ok.to_string(),
        counts.amount_differs.to_string(),
        counts.false_zero.to_string(),
        counts.missing_from_overview.to_string(),
        format!(
            "{}/{}/{}/{}/{}",
            counts.unknown_inside_gap,
            counts.unknown_unnamed_step,
            counts.unknown_not_named,
            counts.unknown_no_joined_rows,
            counts.unknown_not_recorded
        ),
        counts.unsupported.to_string(),
        format!("{}/{}", counts.before_overview, counts.after_overview),
        counts.several_steps.to_string(),
        format!(
            "{}/{}/{}",
            counts.mark_equal, counts.mark_differs, counts.mark_not_compared
        ),
        format!(
            "{}/{}/{}",
            counts.rate_equal, counts.rate_differs, counts.rate_not_compared
        ),
        if market.problems.is_empty() {
            "PASS".to_owned()
        } else {
            format!("FAIL ({})", market.problems.len())
        },
    ]
}

/// The whole report as text.
pub fn render(report: &Report) -> String {
    let mut text = String::new();
    for market in &report.markets {
        let _ = writeln!(
            text,
            "== {} ({} rows{})",
            market.symbol,
            market.rows,
            market
                .recorded
                .map_or_else(String::new, |(first, last)| format!(
                    ", received {} to {}",
                    show_time(first),
                    show_time(last)
                ))
        );
        for line in &market.hours {
            let _ = writeln!(text, "{}", hour_line(&market.symbol, line));
        }
        for gap in &market.gaps {
            let hours: Vec<String> = gap.hours.iter().map(|hour| show_hour(*hour)).collect();
            let _ = writeln!(
                text,
                "{} gap {} = {} USDC/coin over [{}] | overview sum {} (for information: these hours stay unknown)",
                market.symbol,
                signed(gap.total),
                gap.recorded,
                hours.join(", "),
                gap.overview.as_deref().unwrap_or("not available")
            );
        }
        if !market.unnamed.is_empty() {
            let steps: Vec<String> = market.unnamed.iter().map(|step| signed(*step)).collect();
            let _ = writeln!(
                text,
                "{} steps no anchor names: {}",
                market.symbol,
                steps.join(" ")
            );
        }
    }
    let rows: Vec<[String; 15]> = report.markets.iter().map(table_row).collect();
    let widths: Vec<usize> = (0..COLUMNS.len())
        .map(|column| {
            rows.iter()
                .map(|row| row[column].len())
                .chain([COLUMNS[column].len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let line = |cells: Vec<&str>| {
        let padded: Vec<String> = cells
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        format!("| {} |", padded.join(" | "))
    };
    let _ = writeln!(text);
    let _ = writeln!(text, "{}", line(COLUMNS.to_vec()));
    for row in &rows {
        let _ = writeln!(text, "{}", line(row.iter().map(String::as_str).collect()));
    }
    let problems = report.all_problems();
    let _ = writeln!(text);
    for problem in &problems {
        let _ = writeln!(text, "problem: {problem}");
    }
    if problems.is_empty() {
        let _ = writeln!(text, "PASS");
    } else {
        let _ = writeln!(text, "FAIL ({} problems)", problems.len());
    }
    text
}
