//! The mark check's report as text: a block per market (rows, classes,
//! the longest differing run, examples and problems) and a final PASS or
//! FAIL.

use super::mark::{Class, Example, ImageAt, MarketReport, Report, show_time};
use std::fmt::Write;

fn key(slot: Option<i64>, slot_index: Option<i32>) -> String {
    let show = |value: Option<String>| value.unwrap_or_else(|| "-".to_owned());
    format!(
        "({}, {})",
        show(slot.map(|slot| slot.to_string())),
        show(slot_index.map(|index| index.to_string()))
    )
}

fn image(name: &str, image: &Option<ImageAt>) -> String {
    match image {
        Some(image) => format!(
            "{name} {} mid {} ({:+} ms)",
            key(Some(image.slot), image.slot_index),
            image.mid,
            image.after_ms
        ),
        None => format!("{name} none"),
    }
}

fn example(example: &Example) -> String {
    format!(
        "    {} {} stats {} mid {} | {} | {}",
        example.class.name(),
        show_time(example.received_ns),
        key(example.slot, example.slot_index),
        example.mid.as_deref().unwrap_or("-"),
        image("newest image", &example.newest),
        image("next", &example.next)
    )
}

fn percent(part: usize, whole: usize) -> String {
    if whole == 0 {
        return "-".to_owned();
    }
    format!("{:.3}%", part as f64 * 100.0 / whole as f64)
}

fn market(out: &mut String, market: &MarketReport) {
    let counts = &market.counts;
    let compared = counts.compared();
    let _ = writeln!(
        out,
        "{}: {} mark rows in {} files ({} in the window), {} images with a mid in {} events files",
        market.market,
        market.rows,
        market.mark_files,
        market.rows_in_window,
        market.images,
        market.events_files
    );
    let _ = writeln!(
        out,
        "  compared {compared}: equal {} ({}), leads {}, lags {} ({}), intermediate {}, unexplained {} ({}); \
         differing rows equal to the next image {}",
        counts.equal,
        percent(counts.equal, compared),
        counts.leads,
        counts.lags,
        percent(counts.lags, compared),
        counts.intermediate,
        counts.unexplained,
        percent(counts.unexplained, compared),
        counts.equal_to_next_image
    );
    let _ = writeln!(
        out,
        "  not compared: no image before {}, no mid {}, outside the book's segments {}",
        counts.no_image_before, counts.no_mid, counts.outside_events
    );
    if let Some(missing) = market.unrecorded_ns {
        let _ = writeln!(
            out,
            "  window not recorded in both streams: {:.1} s",
            missing as f64 / 1e9
        );
    }
    match market.longest_run {
        Some(run) => {
            let _ = writeln!(
                out,
                "  longest differing run: {} rows, {:.1} s, from {}",
                run.rows,
                run.lasted_ns as f64 / 1e9,
                show_time(run.from_ns)
            );
        }
        None => {
            let _ = writeln!(out, "  longest differing run: none");
        }
    }
    let shown: Vec<&Example> = market
        .examples
        .iter()
        .filter(|example| example.class != Class::NoMid)
        .collect();
    if !shown.is_empty() {
        let _ = writeln!(out, "  examples:");
        for each in shown {
            let _ = writeln!(out, "{}", example(each));
        }
    }
    for problem in &market.problems {
        let _ = writeln!(out, "  problem: {problem}");
    }
    let _ = writeln!(
        out,
        "  {}",
        if market.problems.is_empty() {
            "PASS"
        } else {
            "FAIL"
        }
    );
}

/// The whole report.
pub fn render(report: &Report) -> String {
    let mut out = String::new();
    for each in &report.markets {
        market(&mut out, each);
        out.push('\n');
    }
    for problem in &report.problems {
        let _ = writeln!(out, "problem: {problem}");
    }
    let problems = report.all_problems();
    if problems.is_empty() {
        out.push_str("PASS\n");
    } else {
        let _ = writeln!(out, "FAIL ({} problems)", problems.len());
    }
    out
}
