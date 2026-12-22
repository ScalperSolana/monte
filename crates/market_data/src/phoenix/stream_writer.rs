//! The writer of one market's side stream (`phoenix/funding/` or
//! `phoenix/mark/`), and what the recorder does when it fails: that stream
//! stops for that market, never the book, and never the market's other
//! side stream.
//!
//! A failed writer (a write, a flush or a rotation returned an error) is
//! dropped, and the market's stream is degraded: none of its rows are
//! written, a warning is repeated every 5 minutes, and the exit report lists
//! it. A fresh writer is opened after a back-off of 30 s doubling to a cap
//! of 15 minutes, with its own first file starting when it opens, as after
//! a restart; the caller starts the stream's rows again from there (funding
//! breaks its chain, mark forgets the last row). The market stays degraded
//! until the new writer has written a row. A failure in the run's last
//! release or close is final: it is reported as such, and no new writer is
//! tried.
//!
//! A run's last segment of each side stream ends where the feed stopped, as
//! the events stream's does (see [`super::events_writer`]).

use super::config::MarketConfig;
#[cfg(test)]
use super::events_writer::slow_close;
use super::events_writer::{FeedStop, close_at_feed_stop};
use super::stats_coverage::{ALERT_EVERY, backoff};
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

/// Stream directories whose writers fail every append, for tests.
#[cfg(test)]
pub(super) static FAILING: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// When the writer thread writes a stream's rows through to its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Flush {
    /// As it appends each row: for a stream of a few rows an hour, which a
    /// killed process would otherwise lose since its segment opened.
    EveryRow,
    /// At the first rotation check (once a second) at least this long after
    /// the last flush, on the clock the checks carry: one Avro block per
    /// flush, so a stream of about a row a second still compresses, and a
    /// killed process loses about this long of rows.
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
    /// run's timed flush interval (`PHOENIX_EVENTS_FLUSH_SECONDS`, None
    /// when that is off).
    fn flush(timed: Option<Duration>) -> Flush;
    fn received_ns(&self) -> i64;
    fn to_avro(&self) -> Value;
}

/// The backend on the writer thread: appends, and flushes as the stream's
/// [`Flush`] says.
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
    #[cfg(test)]
    dir: PathBuf,
}

impl Flushing {
    fn flush(&mut self, now_ns: i64) -> Result<()> {
        self.writer.flush()?;
        self.flushed_ns = now_ns;
        self.written
            .fetch_add(std::mem::take(&mut self.unflushed), Ordering::Relaxed);
        Ok(())
    }
}

impl BackgroundAvroWriterBackend for Flushing {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        #[cfg(test)]
        if FAILING.lock().unwrap().contains(&self.dir) {
            anyhow::bail!("injected write failure in {}", self.dir.display());
        }
        self.writer.append(timestamp_ns, value)?;
        self.last_row_ns = self.last_row_ns.max(Some(timestamp_ns));
        self.unflushed += 1;
        if self.flush == Flush::EveryRow {
            self.flush(timestamp_ns)?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        #[cfg(test)]
        slow_close(&self.dir);
        close_at_feed_stop(&mut self.writer, &self.stop, self.last_row_ns)?;
        // Closing finalizes the file: its rows are written.
        self.written
            .fetch_add(std::mem::take(&mut self.unflushed), Ordering::Relaxed);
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
    /// A writer of `R`'s stream whose first file starts at
    /// `recording_start_ns`, and the count of rows it has written.
    fn spawn<R: StreamRow>(
        &self,
        recording_start_ns: i64,
    ) -> Result<(BackgroundAvroWriter, Arc<AtomicU64>)> {
        let written = Arc::new(AtomicU64::new(0));
        let backend = Flushing {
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
            written: Arc::clone(&written),
            unflushed: 0,
            // The first rows are flushed at the first check after them.
            flushed_ns: i64::MIN,
            #[cfg(test)]
            dir: self.data_dir.join(R::STREAM).join(&self.market.market_dir),
        };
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
    /// Wall-clock spans, in nanoseconds, in which the market's stream was
    /// not recorded and that have ended.
    outages: Vec<(i64, i64)>,
    /// The run is ending: a failure now is final, no new writer is tried.
    exiting: bool,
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
        let (writer, written) = spec.spawn::<R>(recording_start_ns)?;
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

    /// The run is ending: the last release and the close follow, and a
    /// failure in either is reported as final rather than retried.
    pub(super) fn begin_exit(&mut self) {
        self.exiting = true;
    }

    /// Close at the end of the run. A failure is only logged: the book's
    /// writers close regardless. Closing waits for the writer, so a reopened
    /// writer's last rows count toward ending the market's degraded state.
    /// Returns the warning logged if closing failed.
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
        Some(format!(
            "{VENUE} {}: {} writes resumed after {}s; no rows were written from {} to {}, which reads as a gap",
            self.symbol(),
            R::STREAM,
            now.saturating_duration_since(since).as_secs(),
            utc(since_ns),
            utc(wall_ns)
        ))
    }

    /// The writer failed: drop it and stop the market's stream until it is
    /// reopened, or for good once the run is ending. Returns the warning,
    /// which it logs.
    fn failed(&mut self, err: &anyhow::Error) -> String {
        let now = Instant::now();
        let wall_ns = now_timestamp_ns().unwrap_or_default();
        self.writer = None;
        self.failures += 1;
        self.last_error = format!("{err:#}");
        self.failed_at.get_or_insert((now, wall_ns));
        self.last_alert = Some(now);
        let line = if self.exiting {
            self.reopen_at = None;
            format!(
                "{VENUE} {}: WARNING: {stream} writer failed while the run was ending; this market's last {stream} rows may not be written: {err:#}",
                self.symbol(),
                stream = R::STREAM
            )
        } else {
            let wait = backoff(self.reopens);
            self.reopen_at = Some(now + wait);
            format!(
                "{VENUE} {}: WARNING: {stream} writer failed; {stream} is not recorded for this market (the book still is), trying a new writer in {}s: {err:#}",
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
        if self.writer.is_none() && self.reopen_at.is_some_and(|at| at <= now) {
            self.reopens += 1;
            match self.spec.spawn::<R>(wall_ns) {
                Ok((writer, written)) => {
                    self.writer = Some(writer);
                    self.written = written;
                    self.reopen_at = None;
                    checked.reopened = true;
                    checked.log.push(format!(
                        "{VENUE} {}: opened a new {} writer (try {}); the market stays degraded until it writes",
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
                "{VENUE} {}: WARNING: {} still not recorded, since {} ({}s); {} writer failures, last: {}",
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
            "{VENUE} {}: {stream} writer failed {} times{}; {stream} not recorded from {}",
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
