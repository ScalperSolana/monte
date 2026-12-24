//! Keep the two Phoenix statistics streams on the same stop time even
//! when their files finish closing at different times.

use crate::rotating_writer::RotatingAvroWriter;
use anyhow::Result;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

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
/// before `last_row_ns`, its newest row. A mid-run close uses wall time.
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
