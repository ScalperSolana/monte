//! How one recorded Phoenix market's trades are ordered against its book
//! images, measured on the archived rows in the order they were received
//! (the order replay and the live stream apply them).
//!
//! Every image and trade carries the Solana `slot` and a `slotIndex`, so a
//! trade can be placed among the images by `(slot, slotIndex)`. Nothing
//! names the image that shows a given trade; the first image at or past the
//! trade's key is taken as the first that can. Per market it reports:
//!
//! - **Lead and lag.** For each trade, the first image received at or past
//!   its key: received after the trade (the trade leads, by how long) or
//!   before it (the book leads). Rows of one socket read share a receive
//!   time and apply in row order, so within one read the row order decides.
//!   A trade with no such image in its run is never shown.
//! - **Side against the book.** A trade at or through the taker's touch of
//!   the image just before it in slot order, between that touch and the
//!   image just after it, unexplained, or unplaced (no image on one side).
//! - **Trades undone by an older image.** When the next image received after
//!   a trade is older than it, that whole-book image puts the traded size
//!   back until an image at or past the trade arrives: how long the trade
//!   showed first, how long the undo lasted, the share of the run's time and
//!   of one-second clock samples inside an undo. An image repeating the key
//!   of the image before it (the recorder's copy of a still book, or Phoenix
//!   sending a key again) is counted apart.
//!
//! Rows are read run by run: a hole between segments (the recorder was
//! down) ends a run, and nothing is matched across it, since replay unseeds
//! the book there. Rows with no place in slot order (slot 0, the recorder's
//! own empty books, or no `slotIndex`) are left out of slot order; such
//! trades are counted as unkeyed.

use std::fmt::Write as _;

/// One second, in ns.
pub const SECOND_NS: i64 = 1_000_000_000;

/// A row's `(slot, slotIndex)`.
pub type Key = (i64, i64);

/// What a row carries, as far as ordering needs.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A whole-book image: its best bid and ask when it shows both sides.
    Image(Option<(f64, f64)>),
    /// A trade: its `tradeSequenceNumber`, the taker's side and the price.
    Trade { id: i64, buy: bool, price: f64 },
}

/// One archived row.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub received_ns: i64,
    /// `None` for a row with no place in slot order.
    pub key: Option<Key>,
    pub event: Event,
}

/// One market's measurement, over every run read.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ordering {
    /// Runs read: stretches of segments with no hole between them.
    pub runs: usize,
    /// Receive time from each run's first row to its last, summed.
    pub span_ns: i64,
    pub images: usize,
    pub trades: usize,
    /// Trades with no place in slot order.
    pub unkeyed_trades: usize,
    /// At or through the taker's touch of the image just before.
    pub through: usize,
    /// Between that touch and the image just after.
    pub between: usize,
    pub unexplained: usize,
    /// No image before or no image after the trade in slot order, in its run.
    pub unplaced: usize,
    /// One line per unexplained trade.
    pub unexplained_lines: Vec<String>,
    /// For each trade the book showed later: ns from the trade to the first
    /// image at or past it.
    pub trade_first_ns: Vec<i64>,
    /// For each trade the book showed first: ns from that image to the trade.
    pub book_first_ns: Vec<i64>,
    /// Trades whose first image at or past them came in the same read.
    pub same_read: usize,
    /// Trades with an image at exactly their key.
    pub same_key: usize,
    /// Trades with no image at or past them in their run.
    pub never_shown: usize,
    /// Trades whose image just before in slot order came after them.
    pub late_prior_image: usize,
    /// Trades the next image received undid.
    pub undone: usize,
    /// Of them, undone by an image repeating the key of the image before it.
    pub undone_by_repeat: usize,
    /// Undos no image at or past the trade ended before the run did.
    pub undo_to_run_end: usize,
    /// How long each undone trade showed before the older image.
    pub shown_before_undo_ns: Vec<i64>,
    /// How long each undo lasted.
    pub undo_ns: Vec<i64>,
    /// Time inside an undo, overlaps merged.
    pub time_in_undo_ns: i64,
    /// One-second clock samples in the runs, and those inside an undo.
    pub samples: usize,
    pub samples_in_undo: usize,
}

impl Ordering {
    /// Measure one market over its runs, each in receive order.
    pub fn measure(market: &str, runs: &[Vec<Row>]) -> Self {
        let mut total = Self::default();
        for run in runs.iter().filter(|run| !run.is_empty()) {
            total.add(Self::measure_run(market, run));
        }
        total
    }

    /// Add another measurement's counts and samples to this one.
    pub fn add(&mut self, other: Self) {
        self.runs += other.runs;
        self.span_ns += other.span_ns;
        self.images += other.images;
        self.trades += other.trades;
        self.unkeyed_trades += other.unkeyed_trades;
        self.through += other.through;
        self.between += other.between;
        self.unexplained += other.unexplained;
        self.unplaced += other.unplaced;
        self.unexplained_lines.extend(other.unexplained_lines);
        self.trade_first_ns.extend(other.trade_first_ns);
        self.book_first_ns.extend(other.book_first_ns);
        self.same_read += other.same_read;
        self.same_key += other.same_key;
        self.never_shown += other.never_shown;
        self.late_prior_image += other.late_prior_image;
        self.undone += other.undone;
        self.undone_by_repeat += other.undone_by_repeat;
        self.undo_to_run_end += other.undo_to_run_end;
        self.shown_before_undo_ns.extend(other.shown_before_undo_ns);
        self.undo_ns.extend(other.undo_ns);
        self.time_in_undo_ns += other.time_in_undo_ns;
        self.samples += other.samples;
        self.samples_in_undo += other.samples_in_undo;
    }

    fn measure_run(market: &str, rows: &[Row]) -> Self {
        let mut out = Self {
            runs: 1,
            span_ns: rows[rows.len() - 1].received_ns - rows[0].received_ns,
            ..Self::default()
        };
        // Keyed images by key: (key, received, row, touch). Ties on a key
        // keep receive order.
        let mut images: Vec<(Key, i64, usize, Option<(f64, f64)>)> = Vec::new();
        // Whether each row is an image repeating the previous image's key.
        let mut repeats = vec![false; rows.len()];
        let mut last_key = None;
        for (at, row) in rows.iter().enumerate() {
            if let (Event::Image(touch), Some(key)) = (&row.event, row.key) {
                repeats[at] = last_key == Some(key);
                last_key = Some(key);
                images.push((key, row.received_ns, at, *touch));
            }
            if matches!(row.event, Event::Image(_)) {
                out.images += 1;
            }
        }
        images.sort_by_key(|image| (image.0, image.2));
        // The first image received (then the first row) at or past each
        // position of `images`.
        let mut first_from: Vec<(i64, usize)> = vec![(i64::MAX, usize::MAX); images.len() + 1];
        for index in (0..images.len()).rev() {
            first_from[index] = first_from[index + 1].min((images[index].1, images[index].2));
        }

        let mut undos: Vec<(i64, i64)> = Vec::new();
        for (at, row) in rows.iter().enumerate() {
            let Event::Trade { id, buy, price } = &row.event else {
                continue;
            };
            out.trades += 1;
            let Some(key) = row.key else {
                out.unkeyed_trades += 1;
                continue;
            };
            let next = images.partition_point(|image| image.0 < key);
            if images.get(next).is_some_and(|image| image.0 == key) {
                out.same_key += 1;
            }
            match first_from[next] {
                (_, usize::MAX) => out.never_shown += 1,
                (received, image_row) => {
                    if received == row.received_ns {
                        out.same_read += 1;
                    }
                    if image_row < at {
                        out.book_first_ns.push(row.received_ns - received);
                    } else {
                        out.trade_first_ns.push(received - row.received_ns);
                    }
                }
            }
            let before = next.checked_sub(1).map(|index| images[index]);
            match (before, images.get(next)) {
                (Some(before), Some(after)) => {
                    if before.1 > row.received_ns {
                        out.late_prior_image += 1;
                    }
                    out.place(market, (*id, *buy, *price), key, before, *after);
                }
                (before, _) => {
                    if before.is_some_and(|before| before.1 > row.received_ns) {
                        out.late_prior_image += 1;
                    }
                    out.unplaced += 1;
                }
            }
            // The next keyed image received after the trade.
            let mut later = rows[at + 1..]
                .iter()
                .enumerate()
                .filter_map(|(offset, row)| match (&row.event, row.key) {
                    (Event::Image(_), Some(image_key)) => {
                        Some((at + 1 + offset, row.received_ns, image_key))
                    }
                    _ => None,
                });
            let Some((older_row, older_ns, older_key)) = later.next() else {
                continue;
            };
            if older_key >= key {
                continue;
            }
            out.undone += 1;
            if repeats[older_row] {
                out.undone_by_repeat += 1;
            }
            out.shown_before_undo_ns.push(older_ns - row.received_ns);
            let until = match later.find(|(_, _, image_key)| *image_key >= key) {
                Some((_, received, _)) => received,
                None => {
                    out.undo_to_run_end += 1;
                    rows[rows.len() - 1].received_ns
                }
            };
            out.undo_ns.push(until - older_ns);
            undos.push((older_ns, until));
        }
        let merged = merge(undos);
        out.time_in_undo_ns = merged.iter().map(|(start, end)| end - start).sum();
        (out.samples, out.samples_in_undo) = clock_samples(
            rows[0].received_ns,
            rows[rows.len() - 1].received_ns,
            &merged,
        );
        out
    }

    /// Place a trade against the touches of the images either side of it.
    fn place(
        &mut self,
        market: &str,
        (id, buy, price): (i64, bool, f64),
        key: Key,
        before: (Key, i64, usize, Option<(f64, f64)>),
        after: (Key, i64, usize, Option<(f64, f64)>),
    ) {
        let touch = |image: Option<(f64, f64)>| image.map(|(bid, ask)| if buy { ask } else { bid });
        let (Some(touch_before), Some(touch_after)) = (touch(before.3), touch(after.3)) else {
            // An image showing one side or none has no touch to place it by.
            self.unplaced += 1;
            return;
        };
        // Live prices divide two rounded quantities. The book price is
        // rounded separately. Allow four representable steps on positive
        // prices, without rounding a multi-fill average to a tick.
        let at = |touch: f64| price.to_bits().abs_diff(touch.to_bits()) <= 4;
        let through = at(touch_before)
            || if buy {
                price > touch_before
            } else {
                price < touch_before
            };
        let between = at(touch_after)
            || (price >= touch_before.min(touch_after) && price <= touch_before.max(touch_after));
        if through {
            self.through += 1;
        } else if between {
            self.between += 1;
        } else {
            self.unexplained += 1;
            self.unexplained_lines.push(format!(
                "{market} unexplained {id} {} {price} at {key:?}: touch before {touch_before} at {:?}, after {touch_after} at {:?}",
                if buy { "Buy" } else { "Sell" },
                before.0,
                after.0
            ));
        }
    }

    /// Trades placed against the book shown later: a trade leads its image.
    pub fn trade_first(&self) -> usize {
        self.trade_first_ns.len()
    }

    /// Trades whose image came first.
    pub fn book_first(&self) -> usize {
        self.book_first_ns.len()
    }
}

/// Intervals sorted and merged where they overlap.
fn merge(mut intervals: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    intervals.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (start, end) in intervals {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    merged
}

/// One-second clock ticks in `(first, last]`, and those inside one of the
/// merged, sorted intervals `[start, end)`.
fn clock_samples(first_ns: i64, last_ns: i64, merged: &[(i64, i64)]) -> (usize, usize) {
    let (mut samples, mut inside, mut at) = (0, 0, 0);
    let mut tick = (first_ns.div_euclid(SECOND_NS) + 1) * SECOND_NS;
    while tick <= last_ns {
        samples += 1;
        while at < merged.len() && merged[at].1 <= tick {
            at += 1;
        }
        if at < merged.len() && merged[at].0 <= tick {
            inside += 1;
        }
        tick += SECOND_NS;
    }
    (samples, inside)
}

/// Nearest-rank percentile of `values`, sorted ascending, in ms.
pub fn percentile_ms(sorted: &[i64], percent: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((percent / 100.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1] as f64 / 1e6)
}

/// The percentiles the report gives, in ms.
pub const PERCENTILES: [f64; 4] = [50.0, 90.0, 99.0, 100.0];

/// `n=… p50=… p90=… p99=… max=…` in ms.
pub fn quantiles(values: &[i64]) -> String {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let mut text = format!("n={}", sorted.len());
    for (percent, name) in PERCENTILES.iter().zip(["p50", "p90", "p99", "max"]) {
        if let Some(value) = percentile_ms(&sorted, *percent) {
            let _ = write!(text, " {name}={value:.3}");
        }
    }
    text
}

fn percent(part: f64, whole: f64) -> f64 {
    if whole > 0.0 {
        100.0 * part / whole
    } else {
        0.0
    }
}

/// The measurement as one text line.
pub fn line(name: &str, ordering: &Ordering) -> String {
    let o = ordering;
    format!(
        "{name}: runs={} span={:.1}s images={} trades={} unkeyed={} | trade_first={} ms[{}] book_first={} ms[{}] same_read={} same_key={} never_shown={} | through_touch={} between={} unexplained={} unplaced={} | late_prior_image={} undone={} by_repeat={} to_run_end={} shown_before_undo_ms[{}] undo_ms[{}] time_in_undo={:.1}s ({:.3}%) clock_samples={} in_undo={} ({:.3}%)",
        o.runs,
        o.span_ns as f64 / 1e9,
        o.images,
        o.trades,
        o.unkeyed_trades,
        o.trade_first(),
        quantiles(&o.trade_first_ns),
        o.book_first(),
        quantiles(&o.book_first_ns),
        o.same_read,
        o.same_key,
        o.never_shown,
        o.through,
        o.between,
        o.unexplained,
        o.unplaced,
        o.late_prior_image,
        o.undone,
        o.undone_by_repeat,
        o.undo_to_run_end,
        quantiles(&o.shown_before_undo_ns),
        quantiles(&o.undo_ns),
        o.time_in_undo_ns as f64 / 1e9,
        percent(o.time_in_undo_ns as f64, o.span_ns as f64),
        o.samples,
        o.samples_in_undo,
        percent(o.samples_in_undo as f64, o.samples as f64),
    )
}

/// The CSV header of [`csv_row`].
pub const CSV_HEADER: &str = "market,runs,span_s,images,trades,unkeyed_trades,trade_first,trade_first_p50_ms,trade_first_p90_ms,trade_first_p99_ms,trade_first_max_ms,book_first,book_first_p50_ms,book_first_p90_ms,book_first_p99_ms,book_first_max_ms,same_read,same_key,never_shown,through_touch,between,unexplained,unplaced,late_prior_image,undone,undone_by_repeat,undo_to_run_end,shown_before_undo_p50_ms,undo_p50_ms,undo_p90_ms,undo_p99_ms,undo_max_ms,time_in_undo_s,time_in_undo_pct,clock_samples,samples_in_undo,samples_in_undo_pct";

/// The measurement as one CSV row; an empty cell where there is no sample.
pub fn csv_row(name: &str, ordering: &Ordering) -> String {
    let o = ordering;
    let ms = |values: &[i64], percents: &[f64]| {
        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        percents
            .iter()
            .map(|percent| {
                percentile_ms(&sorted, *percent)
                    .map_or(String::new(), |value| format!("{value:.3}"))
            })
            .collect::<Vec<_>>()
    };
    let count = |value: usize| value.to_string();
    let mut cells = vec![
        name.to_owned(),
        count(o.runs),
        format!("{:.3}", o.span_ns as f64 / 1e9),
        count(o.images),
        count(o.trades),
        count(o.unkeyed_trades),
        count(o.trade_first()),
    ];
    cells.extend(ms(&o.trade_first_ns, &PERCENTILES));
    cells.push(count(o.book_first()));
    cells.extend(ms(&o.book_first_ns, &PERCENTILES));
    cells.extend(
        [
            o.same_read,
            o.same_key,
            o.never_shown,
            o.through,
            o.between,
            o.unexplained,
            o.unplaced,
            o.late_prior_image,
            o.undone,
            o.undone_by_repeat,
            o.undo_to_run_end,
        ]
        .map(count),
    );
    cells.extend(ms(&o.shown_before_undo_ns, &[50.0]));
    cells.extend(ms(&o.undo_ns, &PERCENTILES));
    cells.push(format!("{:.3}", o.time_in_undo_ns as f64 / 1e9));
    cells.push(format!(
        "{:.4}",
        percent(o.time_in_undo_ns as f64, o.span_ns as f64)
    ));
    cells.push(count(o.samples));
    cells.push(count(o.samples_in_undo));
    cells.push(format!(
        "{:.4}",
        percent(o.samples_in_undo as f64, o.samples as f64)
    ));
    cells.join(",")
}
