//! Track a funding or mark writer's progress separately from its market's
//! activity. A market may have no new rows to write for a long time.
//! Alert if rows are queued without progress. On failure, exclude the
//! dropped rows from the queue and wait for a successful write to recover.

use super::stream_health::show_age;
use crate::recorder_common::now_timestamp_ns;
use monte_venues::phoenix::VENUE;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use tokio::time::{Duration, Instant};

/// Allow slow storage two minutes to make progress before warning.
pub(super) const STUCK_AFTER: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 120 });

/// What a writer thread has done, shared with the recorder's thread.
#[derive(Debug, Default)]
pub(super) struct WriterProgress {
    appended: AtomicU64,
    /// Wall-clock nanoseconds of the last append and the last write-through
    /// (a flush or a close); 0 before the first.
    last_append_ns: AtomicI64,
    last_flush_ns: AtomicI64,
}

impl WriterProgress {
    /// A row was appended.
    pub(super) fn appended(&self) {
        self.appended.fetch_add(1, Ordering::Relaxed);
        self.last_append_ns
            .store(now_timestamp_ns().unwrap_or_default(), Ordering::Relaxed);
    }

    /// The rows appended so far reached the file.
    pub(super) fn flushed(&self) {
        self.last_flush_ns
            .store(now_timestamp_ns().unwrap_or_default(), Ordering::Relaxed);
    }

    fn count(&self) -> u64 {
        self.appended.load(Ordering::Relaxed)
    }
}

/// A writer's state, as [`WriterHealth::state`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriterState {
    Writing,
    Quiet,
    Queued,
    Stuck,
    Degraded,
}

impl WriterState {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Writing => "writing",
            Self::Quiet => "quiet",
            Self::Queued => "queued",
            Self::Stuck => "STUCK",
            Self::Degraded => "DEGRADED",
        }
    }
}

/// One market's writer of one stream, as the recorder sees it.
#[derive(Debug)]
pub(super) struct WriterHealth {
    stream: &'static str,
    progress: Arc<WriterProgress>,
    /// Rows handed to the writer thread, less those a failed writer lost.
    sent: u64,
    /// The thread's count at the last look, and since when nothing was
    /// appended while rows were queued.
    seen: u64,
    waiting_since: Option<Instant>,
    /// Whether the current wait has been warned about as stuck.
    stuck: bool,
    pub(super) stuck_spells: u64,
    pub(super) failures: u64,
    pub(super) degraded: bool,
    /// Why it last came back: from stuck or from degraded.
    pub(super) recovered: Option<String>,
}

impl WriterHealth {
    pub(super) fn new(stream: &'static str, progress: Arc<WriterProgress>) -> Self {
        Self {
            stream,
            progress,
            sent: 0,
            seen: 0,
            waiting_since: None,
            stuck: false,
            stuck_spells: 0,
            failures: 0,
            degraded: false,
            recovered: None,
        }
    }

    /// The progress a writer thread of this stream reports to.
    pub(super) fn progress(&self) -> Arc<WriterProgress> {
        Arc::clone(&self.progress)
    }

    /// `rows` rows were handed to the writer thread.
    pub(super) fn sent(&mut self, rows: u64) {
        self.sent += rows;
    }

    /// Drop failed rows from the queue count.
    pub(super) fn failed(&mut self) {
        self.failures += 1;
        self.degraded = true;
        self.sent = self.progress.count();
        self.waiting_since = None;
        self.stuck = false;
    }

    /// A new writer has written: the market's stream is recorded again.
    pub(super) fn resumed(&mut self, why: String) {
        self.degraded = false;
        self.recovered = Some(why);
    }

    /// Rows handed over and not yet appended.
    pub(super) fn queued(&self) -> u64 {
        self.sent.saturating_sub(self.progress.count())
    }

    /// Note the thread's progress at `now`; the line to log when the writer
    /// becomes stuck or comes back from it.
    pub(super) fn check(&mut self, symbol: &str, now: Instant) -> Option<String> {
        let count = self.progress.count();
        let moved = count != self.seen;
        self.seen = count;
        if self.queued() == 0 || moved {
            self.waiting_since = None;
            if std::mem::take(&mut self.stuck) {
                let why = format!("appending again with {} rows queued", self.queued());
                self.recovered = Some(why.clone());
                return Some(format!(
                    "{VENUE} health {symbol}: {} writer {why}",
                    self.stream
                ));
            }
            if self.queued() == 0 {
                return None;
            }
        }
        let since = *self.waiting_since.get_or_insert(now);
        if !self.stuck && now.saturating_duration_since(since) >= STUCK_AFTER {
            self.stuck = true;
            self.stuck_spells += 1;
            return Some(format!(
                "{VENUE} health {symbol}: WARNING: {} writer has {} rows queued and appended none for {}s",
                self.stream,
                self.queued(),
                now.saturating_duration_since(since).as_secs()
            ));
        }
        None
    }

    pub(super) fn state(&self) -> WriterState {
        if self.degraded {
            WriterState::Degraded
        } else if self.stuck {
            WriterState::Stuck
        } else if self.queued() > 0 {
            WriterState::Queued
        } else if self.progress.count() == 0 {
            WriterState::Quiet
        } else {
            WriterState::Writing
        }
    }

    /// The writer in words: its state, ages, queue and failures.
    pub(super) fn describe(&self, now_ns: i64) -> String {
        let age = |at: &AtomicI64| match at.load(Ordering::Relaxed) {
            0 => "never".to_owned(),
            at => format!("{} ago", show_age(now_ns.saturating_sub(at))),
        };
        let mut text = format!(
            "{} {} (wrote {}, through to the file {}, {} queued, {} failures",
            self.stream,
            self.state().name(),
            age(&self.progress.last_append_ns),
            age(&self.progress.last_flush_ns),
            self.queued(),
            self.failures,
        );
        if self.stuck_spells > 0 {
            text.push_str(&format!(", stuck {} times", self.stuck_spells));
        }
        if let Some(why) = &self.recovered {
            text.push_str(&format!(", last back: {why}"));
        }
        text.push(')');
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_queued_rows_can_trigger_a_stall_warning() {
        let start = Instant::now();
        let mut health = WriterHealth::new("mark", Arc::default());
        assert_eq!(health.state(), WriterState::Quiet);
        assert!(health.check("SOL", start).is_none());
        let later = start + STUCK_AFTER;
        assert!(health.check("SOL", later).is_none());

        health.sent(2);
        assert_eq!(health.state(), WriterState::Queued);
        assert!(health.check("SOL", later).is_none());
        let stalled = later + STUCK_AFTER;
        assert!(health.check("SOL", stalled).is_some());
        assert_eq!(health.state(), WriterState::Stuck);
        assert!(health.check("SOL", stalled).is_none());

        health.progress.appended();
        assert!(health.check("SOL", stalled).is_some());
        assert_eq!(health.state(), WriterState::Queued);
        health.failed();
        assert_eq!(health.state(), WriterState::Degraded);
        assert_eq!(health.queued(), 0);
        assert!(health.check("SOL", stalled + STUCK_AFTER).is_none());
    }
}
