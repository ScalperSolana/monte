//! The events stream's writer for one market, and how a run's writers end.
//!
//! Rows otherwise reach the file only once a 1 MB block fills or the segment
//! closes, so a killed recorder lost every row since its thin markets'
//! segments opened (minutes of book images and trades). The writer thread
//! now flushes the open segment every `PHOENIX_EVENTS_FLUSH_SECONDS`
//! (default 15 s) while rows have come since the last flush, on the 1 s
//! rotation tick the recorder already sends: a kill loses about that much
//! plus the rows still queued for the thread. The interval is measured on
//! the writer thread from when its last flush returned, so on slow storage
//! flushes never queue behind each other. A flush reaches the operating
//! system, not the disk: it survives the process, not the host.
//!
//! The last segment of a run is named for when the feed loop stopped
//! reading ([`FeedStop`]), not for when its writer thread got round to
//! closing it: that comes after the thread drains its queue, and on slow
//! storage it came over a minute later, so the name claimed coverage the
//! run did not have and replay kept the book seeded into it. The stop is
//! never at or before the segment's last row. Every writer of the run
//! (events, funding and mark) is closed at once, each on its own thread,
//! so a slow close costs the run one close rather than one per writer.

use super::MarketRuntime;
use super::config::{Config, MarketConfig};
use super::writer_spec;
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::rotating_writer::RotatingAvroWriter;
use anyhow::{Result, anyhow};
use apache_avro::{Schema, types::Value};
use monte_venues::phoenix::VENUE;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// How often a market's events rows are flushed while rows come. Each
/// flush ends a block, compressed on its own: re-encoding four markets'
/// 15 minutes, 5 s blocks took 3.3 times the bytes of 1 MB blocks, 15 s
/// 1.8 times, so a kill loses up to about 15 s at under twice the bytes.
pub(super) const DEFAULT_EVENTS_FLUSH: Duration = Duration::from_secs(15);

/// Roots whose writers' first close takes this long, for tests: a slow
/// disk at the end of a run. A writer's later closes (the one its drop
/// makes) take no longer than usual, as a close with nothing open does no
/// write.
#[cfg(test)]
pub(super) static SLOW_CLOSE: std::sync::Mutex<Vec<(std::path::PathBuf, Duration)>> =
    std::sync::Mutex::new(Vec::new());

/// Sleep as long as [`SLOW_CLOSE`] asks, the first time a writer under
/// `dir` closes.
#[cfg(test)]
pub(super) fn slow_close(dir: &std::path::Path) {
    static SLOWED: std::sync::Mutex<Vec<std::path::PathBuf>> = std::sync::Mutex::new(Vec::new());
    let wait = SLOW_CLOSE
        .lock()
        .unwrap()
        .iter()
        .find(|(root, _)| dir.starts_with(root))
        .map(|(_, wait)| *wait);
    let mut slowed = SLOWED.lock().unwrap();
    if let Some(wait) = wait
        && !slowed.iter().any(|done| done == dir)
    {
        slowed.push(dir.to_path_buf());
        drop(slowed);
        thread::sleep(wait);
    }
}

/// When the run's feed loop stopped reading, in wall-clock nanoseconds,
/// shared by every writer of the run; unset while it reads.
#[derive(Clone, Debug, Default)]
pub(super) struct FeedStop(Arc<AtomicI64>);

impl FeedStop {
    pub(super) fn set(&self, stopped_ns: i64) {
        self.0.store(stopped_ns, Ordering::Release);
    }

    fn get(&self) -> Option<i64> {
        Some(self.0.load(Ordering::Acquire)).filter(|stopped_ns| *stopped_ns != 0)
    }
}

/// Close `writer`'s open segment where the feed stopped, and never at or
/// before `last_row_ns`, its newest row; at the wall clock while the feed
/// still reads (a writer that failed mid-run).
pub(super) fn close_at_feed_stop(
    writer: &mut RotatingAvroWriter,
    stop: &FeedStop,
    last_row_ns: Option<i64>,
) -> Result<()> {
    match stop.get() {
        Some(stopped_ns) => writer.close_at(
            last_row_ns.map_or(stopped_ns, |last| stopped_ns.max(last.saturating_add(1))),
        ),
        None => writer.close(),
    }
}

/// The events stream's backend: a rotating writer that flushes on a timer
/// and closes at the feed's stop.
pub(super) struct EventsBackend {
    writer: RotatingAvroWriter,
    stop: FeedStop,
    last_row_ns: Option<i64>,
    /// None: rows wait for a full block, as before.
    flush_every: Option<Duration>,
    /// Rows have been appended since the last flush.
    unflushed: bool,
    /// When the last flush returned, on this thread's clock.
    flushed_at: Instant,
    #[cfg(test)]
    pub(super) flushes: u64,
    #[cfg(test)]
    pub(super) fail_flush: bool,
    #[cfg(test)]
    dir: std::path::PathBuf,
}

impl EventsBackend {
    pub(super) fn new(
        writer: RotatingAvroWriter,
        stop: FeedStop,
        flush_every: Option<Duration>,
        #[cfg(test)] dir: std::path::PathBuf,
    ) -> Self {
        Self {
            writer,
            stop,
            last_row_ns: None,
            flush_every,
            unflushed: false,
            flushed_at: Instant::now(),
            #[cfg(test)]
            flushes: 0,
            #[cfg(test)]
            fail_flush: false,
            #[cfg(test)]
            dir,
        }
    }

    /// Flush the open segment if rows have come since the last flush and
    /// that returned at least the interval before `now`.
    pub(super) fn flush_if_due(&mut self, now: Instant) -> Result<()> {
        let Some(every) = self.flush_every else {
            return Ok(());
        };
        if !self.unflushed || now.saturating_duration_since(self.flushed_at) < every {
            return Ok(());
        }
        #[cfg(test)]
        {
            if self.fail_flush {
                anyhow::bail!("injected flush failure");
            }
            self.flushes += 1;
        }
        self.writer.flush()?;
        self.unflushed = false;
        self.flushed_at = Instant::now();
        Ok(())
    }
}

impl BackgroundAvroWriterBackend for EventsBackend {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        self.writer.append(timestamp_ns, value)?;
        self.last_row_ns = self.last_row_ns.max(Some(timestamp_ns));
        self.unflushed = true;
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        #[cfg(test)]
        slow_close(&self.dir);
        close_at_feed_stop(&mut self.writer, &self.stop, self.last_row_ns)
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        self.writer.close_expired(now_ns)?;
        self.flush_if_due(Instant::now())
    }
}

/// Start a market's events writer on its own thread.
pub(super) fn spawn(
    config: &Config,
    schema: &'static Schema,
    market: &MarketConfig,
    recording_start_ns: i64,
    stop: &FeedStop,
) -> Result<BackgroundAvroWriter> {
    let spec = writer_spec(
        "events",
        schema,
        config.avro_codec.codec(),
        config.data_dir.clone(),
        market,
        recording_start_ns,
        config.segment_duration,
    );
    #[cfg(test)]
    let dir = spec.dataset_dir.join(&spec.market_dir);
    let backend = EventsBackend::new(
        RotatingAvroWriter::new(spec),
        stop.clone(),
        config.events_flush,
        #[cfg(test)]
        dir,
    );
    BackgroundAvroWriter::spawn(
        VENUE,
        format!("phoenix-avro-{}", market.instrument_symbol),
        backend,
    )
}

/// A writer's close: on a thread of its own, or done here when no thread
/// could be started.
enum Closing<'scope> {
    Running(thread::ScopedJoinHandle<'scope, Result<()>>),
    Done(Result<()>),
}

impl<'scope> Closing<'scope> {
    fn start<'env>(
        scope: &'scope thread::Scope<'scope, 'env>,
        name: String,
        close: impl FnOnce() -> Result<()> + Send + 'scope,
    ) -> Self {
        // The close goes to the thread once it runs, so a close the OS
        // gives no thread to still runs, here.
        let (sender, receiver) = mpsc::channel::<Box<dyn FnOnce() -> Result<()> + Send + 'scope>>();
        let spawned = thread::Builder::new()
            .name(name)
            .spawn_scoped(scope, move || {
                receiver.recv().map_or(Ok(()), |close| close())
            });
        match spawned {
            Ok(handle) => {
                let _ = sender.send(Box::new(close));
                Closing::Running(handle)
            }
            Err(_) => Closing::Done(close()),
        }
    }

    fn finish(self) -> Result<()> {
        match self {
            Closing::Running(handle) => handle
                .join()
                .unwrap_or_else(|_| Err(anyhow!("{VENUE} writer close panicked"))),
            Closing::Done(result) => result,
        }
    }
}

/// Close every market's events, funding and mark writers at once, and
/// return the first events writer's failure. Each close waits for its
/// writer thread to drain its queue and finalize its segment; one after
/// another, on storage that stalled each write, four markets' eight took
/// ten minutes. A side stream writer's failure is only logged, as before.
pub(super) fn close_all(markets: &mut [MarketRuntime]) -> Result<()> {
    thread::scope(|scope| {
        let mut events = Vec::new();
        let mut side = Vec::new();
        for market in markets.iter_mut() {
            let symbol = &market.config.instrument_symbol;
            let (writer, funding_writer, mark_writer) =
                (&mut market.writer, &mut market.funding, &mut market.mark);
            events.push(Closing::start(
                scope,
                format!("phoenix-close-{symbol}"),
                move || writer.close(),
            ));
            side.push(Closing::start(
                scope,
                format!("phoenix-close-funding-{symbol}"),
                move || {
                    funding_writer.close();
                    Ok(())
                },
            ));
            side.push(Closing::start(
                scope,
                format!("phoenix-close-mark-{symbol}"),
                move || {
                    mark_writer.close();
                    Ok(())
                },
            ));
        }
        for closing in side {
            let _ = closing.finish();
        }
        // Every close is waited for; the first failure is returned.
        let mut first = Ok(());
        for closing in events {
            let closed = closing.finish();
            if first.is_ok() {
                first = closed;
            }
        }
        first
    })
}
