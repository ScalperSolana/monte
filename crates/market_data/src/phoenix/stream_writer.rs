//! One market's funding or mark writer. A write, flush or rotation
//! failure affects only this stream. Reopen with exponential backoff
//! and a fresh segment, then wait for the first successful write before
//! declaring recovery. The caller resets the funding chain or the
//! retained mark when the corresponding writer reopens.

use super::config::MarketConfig;
use super::events_writer::{FeedStop, close_at_feed_stop};
use super::stats_coverage::{ALERT_EVERY, backoff};
use super::writer_health::{WriterHealth, WriterProgress};
use super::writer_spec;
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::recorder_common::now_timestamp_ns;
use crate::rotating_writer::RotatingAvroWriter;
use anyhow::Result;
use apache_avro::{Codec, Schema, types::Value};
use chrono::{TimeZone, Utc};
use monte_venues::phoenix::VENUE;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// When the writer thread writes a stream's rows through to its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Flush {
    /// Flush each append on sparse streams so a crash cannot discard an
    /// entire open segment's buffered rows.
    EveryRow,
    /// Batch more frequent rows into a single Avro block for compression.
    /// Flush on the first rotation check after the interval elapses.
    After(Duration),
}

/// A row of a side stream, and the stream it goes to.
pub(super) trait StreamRow: Send + 'static {
    /// The stream's directory under `phoenix/`, its `stream` header and its
    /// name in the logs.
    const STREAM: &'static str;
    /// The writer thread's label in its own errors.
    const LABEL: &'static str;
    /// How the writer thread writes the stream's rows through, given the
    /// configured flush interval, if any.
    fn flush(timed: Option<Duration>) -> Flush;
    fn received_ns(&self) -> i64;
    fn to_avro(&self) -> Value;
}

/// Apply the stream's [`Flush`] policy on the background writer thread.
struct Flushing {
    writer: RotatingAvroWriter,
    flush: Flush,
    stop: FeedStop,
    last_row_ns: Option<i64>,
    /// Rows written through to the file.
    written: Arc<AtomicU64>,
    /// Rows appended since the last flush.
    unflushed: u64,
    /// The wall-clock time of the last flush, in nanoseconds; `i64::MIN`
    /// before the first.
    flushed_ns: i64,
    /// What it has done, for the market's writer health.
    progress: Arc<WriterProgress>,
}

impl Flushing {
    fn flush(&mut self, now_ns: i64) -> Result<()> {
        self.writer.flush()?;
        self.flushed_ns = now_ns;
        self.written
            .fetch_add(std::mem::take(&mut self.unflushed), Ordering::Relaxed);
        self.progress.flushed();
        Ok(())
    }
}

impl BackgroundAvroWriterBackend for Flushing {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        self.writer.append(timestamp_ns, value)?;
        self.progress.appended();
        self.last_row_ns = self.last_row_ns.max(Some(timestamp_ns));
        self.unflushed += 1;
        if self.flush == Flush::EveryRow {
            self.flush(timestamp_ns)?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        close_at_feed_stop(&mut self.writer, &self.stop, self.last_row_ns)?;
        // Closing finalizes the file: its rows are written.
        self.written
            .fetch_add(std::mem::take(&mut self.unflushed), Ordering::Relaxed);
        self.progress.flushed();
        Ok(())
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        self.writer.close_expired(now_ns)?;
        if let Flush::After(every) = self.flush
            && self.unflushed > 0
            && now_ns.saturating_sub(self.flushed_ns)
                >= i64::try_from(every.as_nanos()).unwrap_or(i64::MAX)
        {
            self.flush(now_ns)?;
        }
        Ok(())
    }
}

/// What opening a market's stream writer takes.
pub(super) struct StreamSpec {
    pub(super) schema: &'static Schema,
    pub(super) codec: Codec,
    pub(super) data_dir: PathBuf,
    pub(super) market: MarketConfig,
    pub(super) segment_duration: Option<Duration>,
    /// Where the run's feed stopped, once it has.
    pub(super) stop: FeedStop,
    /// The run's timed flush interval, None when it is off (see
    /// [`StreamRow::flush`]).
    pub(super) timed_flush: Option<Duration>,
}

impl StreamSpec {
    fn backend<R: StreamRow>(
        &self,
        recording_start_ns: i64,
        progress: Arc<WriterProgress>,
    ) -> Flushing {
        Flushing {
            writer: RotatingAvroWriter::new(writer_spec(
                R::STREAM,
                self.schema,
                self.codec,
                self.data_dir.clone(),
                &self.market,
                recording_start_ns,
                self.segment_duration,
            )),
            flush: R::flush(self.timed_flush),
            stop: self.stop.clone(),
            last_row_ns: None,
            written: Arc::default(),
            unflushed: 0,
            // The first rows are flushed at the first check after them.
            flushed_ns: i64::MIN,
            progress,
        }
    }

    /// A writer of `R`'s stream whose first file starts at
    /// `recording_start_ns`, reporting to `progress`, and the count of rows
    /// it has written.
    fn spawn<R: StreamRow>(
        &self,
        recording_start_ns: i64,
        progress: Arc<WriterProgress>,
    ) -> Result<(BackgroundAvroWriter, Arc<AtomicU64>)> {
        let backend = self.backend::<R>(recording_start_ns, progress);
        let written = Arc::clone(&backend.written);
        let writer = BackgroundAvroWriter::spawn(
            R::LABEL,
            format!("phoenix-{}-{}", R::STREAM, self.market.instrument_symbol),
            backend,
        )?;
        Ok((writer, written))
    }
}

/// One market's writer of `R`'s stream, and whether it is degraded.
pub(super) struct StreamWriter<R> {
    spec: StreamSpec,
    /// None while failed, until it is reopened.
    writer: Option<BackgroundAvroWriter>,
    written: Arc<AtomicU64>,
    /// When the current failure was seen (and its wall-clock time), while
    /// the market is degraded.
    failed_at: Option<(Instant, i64)>,
    /// Reopens tried since the market became degraded.
    reopens: u32,
    reopen_at: Option<Instant>,
    last_alert: Option<Instant>,
    last_error: String,
    failures: u64,
    /// From failure detection to confirmed recovery, in wall-clock nanoseconds.
    outages: Vec<(i64, i64)>,
    /// End recovery when the feed stops.
    exiting: bool,
    /// Whether it writes, for the market's health line.
    pub(super) health: WriterHealth,
    row: PhantomData<fn(R)>,
}

/// What [`StreamWriter::check`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Checked {
    /// A fresh writer was opened: the caller starts the stream's rows
    /// again, so its first row does not lean on the ones it lost.
    pub(super) reopened: bool,
    /// Lines to log.
    pub(super) log: Vec<String>,
}

impl<R: StreamRow> StreamWriter<R> {
    pub(super) fn open(spec: StreamSpec, recording_start_ns: i64) -> Result<Self> {
        let health = WriterHealth::new(R::STREAM, Arc::default());
        let (writer, written) = spec.spawn::<R>(recording_start_ns, health.progress())?;
        Ok(Self {
            spec,
            writer: Some(writer),
            written,
            failed_at: None,
            reopens: 0,
            reopen_at: None,
            last_alert: None,
            last_error: String::new(),
            failures: 0,
            outages: Vec::new(),
            exiting: false,
            health,
            row: PhantomData,
        })
    }

    fn symbol(&self) -> &str {
        &self.spec.market.venue_symbol
    }

    /// Whether the market's stream is not being recorded: its writer
    /// failed, and no reopened writer has written yet.
    pub(super) fn degraded(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Hold rows for the next release; nothing while there is no writer.
    pub(super) fn hold(&mut self, rows: impl IntoIterator<Item = R>) {
        if let Some(writer) = &mut self.writer {
            for row in rows {
                writer.hold(row.received_ns(), row.to_avro());
                self.health.sent(1);
            }
        }
    }

    pub(super) fn release(&mut self) {
        if let Some(writer) = &mut self.writer
            && let Err(err) = writer.release()
        {
            self.failed(&err);
        }
    }

    pub(super) fn close_expired(&mut self, now_ns: i64) {
        if let Some(writer) = &mut self.writer
            && let Err(err) = writer.close_expired(now_ns)
        {
            self.failed(&err);
        }
    }

    /// Disable retries before the final release and close.
    pub(super) fn begin_exit(&mut self) {
        self.exiting = true;
    }

    /// Drain queued rows, check for recovery and report any final failure.
    pub(super) fn close(&mut self) -> Option<String> {
        let writer = self.writer.as_mut()?;
        match writer.close() {
            Ok(()) => {
                if let Some(line) =
                    self.resumed(Instant::now(), now_timestamp_ns().unwrap_or_default())
                {
                    eprintln!("{line}");
                }
                None
            }
            Err(err) => Some(self.failed(&err)),
        }
    }

    /// End the degraded state once a reopened writer has written a row.
    fn resumed(&mut self, now: Instant, wall_ns: i64) -> Option<String> {
        let (since, since_ns) = self.failed_at?;
        if self.writer.is_none() || self.written.load(Ordering::Relaxed) == 0 {
            return None;
        }
        self.failed_at = None;
        self.reopens = 0;
        self.outages.push((since_ns, wall_ns));
        self.health.resumed(format!(
            "a new writer wrote its first rows after {}s",
            now.saturating_duration_since(since).as_secs()
        ));
        Some(format!(
            "{VENUE} {}: {} writes resumed after {}s (degraded from {} to {})",
            self.symbol(),
            R::STREAM,
            now.saturating_duration_since(since).as_secs(),
            utc(since_ns),
            utc(wall_ns)
        ))
    }

    /// Drop a failed writer, log the failure and schedule a retry unless exiting.
    fn failed(&mut self, err: &anyhow::Error) -> String {
        let now = Instant::now();
        let wall_ns = now_timestamp_ns().unwrap_or_default();
        self.writer = None;
        self.failures += 1;
        self.health.failed();
        self.last_error = format!("{err:#}");
        self.failed_at.get_or_insert((now, wall_ns));
        self.last_alert = Some(now);
        let line = if self.exiting {
            self.reopen_at = None;
            format!(
                "{VENUE} {}: WARNING: {stream} writer failed at shutdown. The final rows may be missing. {err:#}",
                self.symbol(),
                stream = R::STREAM
            )
        } else {
            let wait = backoff(self.reopens);
            self.reopen_at = Some(now + wait);
            format!(
                "{VENUE} {}: WARNING: {stream} writer failed. Retrying in {}s. {err:#}",
                self.symbol(),
                wait.as_secs(),
                stream = R::STREAM
            )
        };
        eprintln!("{line}");
        line
    }

    /// Reopen a failed writer once its back-off has passed, note a reopened
    /// one's first write, and repeat the warning while degraded.
    pub(super) fn check(&mut self, now: Instant, wall_ns: i64) -> Checked {
        let mut checked = Checked::default();
        if let Some(line) = self.resumed(now, wall_ns) {
            checked.log.push(line);
            return checked;
        }
        let Some((since, since_ns)) = self.failed_at else {
            return checked;
        };
        if !self.exiting && self.writer.is_none() && self.reopen_at.is_some_and(|at| at <= now) {
            self.reopens += 1;
            match self.spec.spawn::<R>(wall_ns, self.health.progress()) {
                Ok((writer, written)) => {
                    self.writer = Some(writer);
                    self.written = written;
                    self.reopen_at = None;
                    checked.reopened = true;
                    checked.log.push(format!(
                        "{VENUE} {}: opened a new {} writer (try {}). Waiting for a successful write",
                        self.symbol(),
                        R::STREAM,
                        self.reopens
                    ));
                }
                Err(err) => {
                    self.failed(&err);
                }
            }
        }
        if self
            .last_alert
            .is_none_or(|last| now.saturating_duration_since(last) >= ALERT_EVERY)
        {
            self.last_alert = Some(now);
            checked.log.push(format!(
                "{VENUE} {}: WARNING: {} degraded since {} ({}s). {} writer failures, last error {}",
                self.symbol(),
                R::STREAM,
                utc(since_ns),
                now.saturating_duration_since(since).as_secs(),
                self.failures,
                self.last_error
            ));
        }
        checked
    }

    /// The exit report's line for this market, if its writer ever failed.
    pub(super) fn report(&self) -> Option<String> {
        if self.failures == 0 {
            return None;
        }
        let mut spans: Vec<String> = self
            .outages
            .iter()
            .map(|(from, to)| format!("{} to {}", utc(*from), utc(*to)))
            .collect();
        if let Some((_, since_ns)) = self.failed_at {
            spans.push(format!("{} until the end of the run", utc(since_ns)));
        }
        Some(format!(
            "{VENUE} {}: {stream} writer failed {} times{}. Degraded from {}",
            self.symbol(),
            self.failures,
            if self.degraded() {
                ", still degraded at exit"
            } else {
                ""
            },
            spans.join(", and from "),
            stream = R::STREAM
        ))
    }
}

/// A wall-clock time in nanoseconds, as UTC with milliseconds.
fn utc(ns: i64) -> String {
    Utc.timestamp_nanos(ns)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::phoenix::funding::{FundingRow, FundingTracker, StatsEntry};
    use crate::phoenix::funding_writer::FundingWriter;
    use crate::phoenix::mark::MarkRow;
    use crate::phoenix::tests::units;
    use crate::test_env::{segment_files, with_env};
    use apache_avro::Reader;
    use std::fs::{self, File};
    use std::path::Path;
    use std::sync::LazyLock;

    const SECOND: i64 = 1_000_000_000;
    const START: i64 = 1_800_000_000 * SECOND;
    static FUNDING: LazyLock<Schema> = LazyLock::new(|| {
        Schema::parse_str(include_str!("../../schemas/phoenix_funding.avsc")).unwrap()
    });
    static MARK: LazyLock<Schema> = LazyLock::new(|| {
        Schema::parse_str(include_str!("../../schemas/phoenix_mark.avsc")).unwrap()
    });

    fn with_root(test: impl FnOnce(&Path)) {
        with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
            let dir = std::env::temp_dir().join(format!(
                "phoenix-writer-{}-{}",
                std::process::id(),
                now_timestamp_ns().unwrap()
            ));
            fs::create_dir(&dir).unwrap();
            test(&dir);
            fs::remove_dir_all(dir).unwrap();
        });
    }

    fn spec(dir: &Path, schema: &'static Schema, stop: &FeedStop) -> StreamSpec {
        StreamSpec {
            schema,
            codec: Codec::Null,
            data_dir: dir.to_owned(),
            market: MarketConfig {
                venue_symbol: "SOL".to_owned(),
                instrument_symbol: "SOLUSDCP".to_owned(),
                definition_json: "{}".to_owned(),
                units: units("SOL"),
            },
            segment_duration: Some(Duration::from_secs(900)),
            stop: stop.clone(),
            timed_flush: Some(Duration::from_secs(15)),
        }
    }

    fn seed(at: i64) -> FundingRow {
        let entry = StatsEntry {
            counter: 54_014,
            venue_ns: at,
            slot: Some(1),
            slot_index: Some(0),
            mark_price: None,
            mark_price_slot: None,
            oracle_price: None,
        };
        FundingTracker::new("SOL", units("SOL"))
            .on_stats(&entry, at, at)
            .unwrap()
            .pop()
            .unwrap()
    }

    fn mark(at: i64) -> MarkRow {
        MarkRow {
            received_ns: at,
            venue_ns: at,
            slot: Some(10),
            slot_index: Some(1),
            symbol: "SOL".to_owned(),
            mark_price: "55.71".to_owned(),
            mark_price_ticks: Some(5571),
            mark_price_slot: Some(10),
            oracle_price: None,
            mid_price: None,
            open_interest: None,
        }
    }

    fn rows(path: &Path) -> usize {
        Reader::new(File::open(path).unwrap())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len()
    }

    #[test]
    fn stats_writers_flush_independently_and_close_at_the_feed_stop() {
        with_root(|root| {
            let stop = FeedStop::default();
            let mut funding =
                spec(root, &FUNDING, &stop).backend::<FundingRow>(START, Arc::default());
            let mut marks = spec(root, &MARK, &stop).backend::<MarkRow>(START, Arc::default());
            funding.append(START, seed(START).to_avro()).unwrap();
            marks.append(START, mark(START).to_avro()).unwrap();
            let funding_dir = root.join("funding/SOLUSDCP");
            let mark_dir = root.join("mark/SOLUSDCP");
            assert_eq!(rows(&segment_files(&funding_dir)[0]), 1);
            assert_eq!(marks.written.load(Ordering::Relaxed), 0);
            marks.close_expired(START + SECOND).unwrap();
            let path = &segment_files(&mark_dir)[0];
            assert_eq!(rows(path), 1);
            let second = START + 2 * SECOND;
            marks.append(second, mark(second).to_avro()).unwrap();
            marks.close_expired(START + 15 * SECOND).unwrap();
            assert_eq!(rows(path), 1);
            marks.close_expired(START + 16 * SECOND).unwrap();
            assert_eq!(rows(path), 2);
            let end = START + 20 * SECOND;
            stop.set(end);
            funding.close().unwrap();
            marks.close().unwrap();
            for dir in [funding_dir, mark_dir] {
                assert!(segment_files(&dir)[0].ends_with(format!("{START}_{end}.avro")));
            }
        });
    }

    #[test]
    fn funding_recovers_only_after_a_new_row_and_keeps_the_last_row_inside_the_segment() {
        with_root(|root| {
            let stop = FeedStop::default();
            let mut writer = FundingWriter::open(spec(root, &FUNDING, &stop), START).unwrap();
            // Block directory creation on the actual writer thread. Closing
            // waits for the append, so this needs no sleeps or test hooks.
            let path = root.join("funding");
            fs::write(&path, "obstruction").unwrap();
            writer.hold([seed(START)]);
            assert!(writer.close().is_some());
            assert!(writer.degraded());
            assert_eq!(writer.health.queued(), 0);
            fs::remove_file(&path).unwrap();
            let retry = writer.reopen_at.unwrap();
            let reopened = START + 30 * SECOND;
            assert!(
                !writer
                    .check(retry - Duration::from_nanos(1), reopened)
                    .reopened
            );
            writer.hold([seed(reopened - 1)]);
            assert!(writer.check(retry, reopened).reopened);
            assert!(writer.degraded());
            let last = reopened + SECOND;
            writer.hold([seed(last)]);
            writer.begin_exit();
            stop.set(last);
            assert_eq!(writer.close(), None);
            assert!(!writer.degraded());
            let files = segment_files(&path);
            assert_eq!(files.len(), 1);
            assert!(files[0].ends_with(format!("{reopened}_{}.avro", last + 1)));
            assert_eq!(rows(&files[0]), 1);
        });
    }
}
