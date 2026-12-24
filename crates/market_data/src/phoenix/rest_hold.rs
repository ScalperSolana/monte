//! Waiting out Phoenix's HTTP 429s, in this run and across restarts.
//!
//! The recorder makes two kinds of REST request to one API: the market list
//! at startup, and the funding anchor poller's market views. A 429 from
//! either holds both, for as long as its `Retry-After` asks:
//!
//! - `Retry-After` is read as whole seconds or as an HTTP date (the
//!   IMF-fixdate `Sun, 06 Nov 1994 08:49:37 GMT`, or the obsolete RFC 850
//!   and asctime forms). A delay under [`MIN_HOLD`], `0` or a date already
//!   past included, waits [`MIN_HOLD`], so a run of 429s never turns into a
//!   tight loop.
//! - A missing or unreadable header (`soon`, a negative number, a malformed
//!   date) waits the caller's default: at startup [`STARTUP_BACKOFF`],
//!   doubling for each such 429 in a row; in the poller its fixed
//!   `default_backoff`, 30 s.
//! - A delay over [`MAX_HOLD`] (15 minutes) waits [`MAX_HOLD`], and the log
//!   line says the wait was capped and how long the API asked for: the next
//!   request then goes before the API's time, and a further 429 holds again.
//!   The cap keeps one bad header from parking the recorder for hours.
//!
//! The hold is saved, before the wait starts, as the Unix time in
//! nanoseconds before which no request goes, in `.rest-hold` in the
//! venue's directory (`$MARKET_DATA_ROOT/phoenix/`, beside the archive's
//! `.writer.lock`; nothing reads that directory but this recorder, and the
//! archive and its uploads only take `.avro` segments under `events/` and
//! `funding/`). It is written to a temporary file and renamed into place.
//! A recorder that starts, crashed or restarted mid-hold, reads it before
//! its first request and waits out what is left, and so does the poller
//! when it starts; a saved time more than [`MAX_HOLD`] ahead (a clock that
//! jumped back) waits [`MAX_HOLD`]. The file is removed once the market
//! list is fetched. A hold that cannot be saved or read is logged, never
//! fatal: the run still waits it out in memory.

use monte_venues::phoenix::VENUE;
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FetchError {
    /// The API answered HTTP 429. `retry_after` is its `Retry-After` header
    /// as sent, unparsed, if it sent one.
    RateLimited {
        retry_after: Option<String>,
        message: String,
    },
    /// Anything else: no answer, another failed status, a body that does
    /// not parse, or a symbol that does not resolve.
    Failed(String),
}

use std::future::Future;
use std::path::{Path, PathBuf};
use tokio::time::{Duration, sleep};

/// The longest one 429 holds the REST requests.
pub(super) const MAX_HOLD: Duration = Duration::from_secs(15 * 60);

/// The shortest one 429 holds them, whatever its `Retry-After` says.
pub(super) const MIN_HOLD: Duration = Duration::from_secs(1);

/// The first wait after a startup 429 without a usable `Retry-After`; each
/// such 429 in a row waits twice as long, up to [`MAX_HOLD`].
pub(super) const STARTUP_BACKOFF: Duration = Duration::from_secs(30);

/// The saved hold's file name in the venue's directory.
pub(super) const HOLD_FILE: &str = ".rest-hold";

/// A `Retry-After` value as a delay from `now_ns` (Unix nanoseconds), or
/// `None` when it is neither whole seconds nor an HTTP date. A date
/// already past is a zero delay.
pub(super) fn parse_retry_after(raw: &str, now_ns: i64) -> Option<Duration> {
    let raw = raw.trim();
    if !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()) {
        // Past u64 seconds is past any cap: read it as the longest delay.
        return Some(raw.parse().map_or(Duration::MAX, Duration::from_secs));
    }
    let at_ns = http_date_ns(raw)?;
    Some(Duration::from_nanos(
        u64::try_from(at_ns.saturating_sub(now_ns)).unwrap_or(0),
    ))
}

/// An HTTP date (RFC 9110 section 5.6.7) as Unix nanoseconds.
fn http_date_ns(raw: &str) -> Option<i64> {
    use chrono::NaiveDateTime;
    // IMF-fixdate, RFC 850, asctime. All are GMT.
    let parsed = NaiveDateTime::parse_from_str(raw, "%a, %d %b %Y %H:%M:%S GMT")
        .or_else(|_| NaiveDateTime::parse_from_str(raw, "%A, %d-%b-%y %H:%M:%S GMT"))
        .or_else(|_| NaiveDateTime::parse_from_str(raw, "%a %b %e %H:%M:%S %Y"))
        .ok()?;
    parsed.and_utc().timestamp_nanos_opt()
}

/// How long one 429 holds the requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Hold {
    pub(super) wait: Duration,
    /// The delay the API asked for, when it was over [`MAX_HOLD`].
    pub(super) capped_from: Option<Duration>,
}

/// The hold for a 429 that asked for `asked` (`None`: no usable
/// `Retry-After`, so `default`).
pub(super) fn hold_for(asked: Option<Duration>, default: Duration) -> Hold {
    let wait = asked.map_or(default, |asked| asked.max(MIN_HOLD));
    Hold {
        wait: wait.min(MAX_HOLD),
        capped_from: (wait > MAX_HOLD).then_some(wait),
    }
}

impl Hold {
    /// What the log says about the wait.
    pub(super) fn describe(&self) -> String {
        let seconds = |duration: Duration| format!("{:.1}s", duration.as_secs_f64());
        match self.capped_from {
            None => format!("waiting {}", seconds(self.wait)),
            Some(asked) => format!(
                "waiting {}, capped from the {} asked, so the next request goes early",
                seconds(self.wait),
                if asked == Duration::MAX {
                    "more than u64 seconds".to_owned()
                } else {
                    seconds(asked)
                }
            ),
        }
    }
}

/// The hold saved in the venue's directory, or nowhere (tests that do not
/// look at it).
#[derive(Clone, Debug)]
pub(super) struct SavedHold {
    path: Option<PathBuf>,
}

impl SavedHold {
    /// The hold file in `venue_dir`.
    pub(super) fn at(venue_dir: &Path) -> Self {
        Self {
            path: Some(venue_dir.join(HOLD_FILE)),
        }
    }

    /// No file: holds last only as long as the run.
    #[cfg(test)]
    pub(super) fn nowhere() -> Self {
        Self { path: None }
    }

    /// How long the saved hold has left at `now_ns`, at most [`MAX_HOLD`].
    /// No file, a time already past, or a file that cannot be read is zero;
    /// the last is logged.
    pub(super) fn remaining(&self, now_ns: i64) -> Duration {
        let Some(path) = &self.path else {
            return Duration::ZERO;
        };
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Duration::ZERO,
            Err(err) => {
                eprintln!(
                    "{VENUE}: WARNING: could not read the saved REST hold {}: {err}; not waiting for it",
                    path.display()
                );
                return Duration::ZERO;
            }
        };
        let Ok(until_ns) = text.trim().parse::<i64>() else {
            eprintln!(
                "{VENUE}: WARNING: the saved REST hold {} holds {:?}, not a time; not waiting for it",
                path.display(),
                text.trim()
            );
            return Duration::ZERO;
        };
        let left =
            Duration::from_nanos(u64::try_from(until_ns.saturating_sub(now_ns)).unwrap_or(0));
        if left > MAX_HOLD {
            eprintln!(
                "{VENUE}: WARNING: the saved REST hold {} ends {}s from now, past the {}s cap (a clock that moved back?); waiting {}s",
                path.display(),
                left.as_secs(),
                MAX_HOLD.as_secs(),
                MAX_HOLD.as_secs()
            );
            return MAX_HOLD;
        }
        left
    }

    /// Save a hold until `until_ns`, replacing any saved before. A failure
    /// is logged: the caller still waits in memory.
    pub(super) fn save(&self, until_ns: i64) {
        let Some(path) = &self.path else {
            return;
        };
        let written = (|| {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let temporary = path.with_extension("tmp");
            std::fs::write(&temporary, format!("{until_ns}\n"))?;
            std::fs::rename(&temporary, path)
        })();
        if let Err(err) = written {
            eprintln!(
                "{VENUE}: WARNING: could not save the REST hold to {}: {err}; a restart before it ends may ask early",
                path.display()
            );
        }
    }

    /// Remove the saved hold, if any.
    pub(super) fn clear(&self) {
        let Some(path) = &self.path else {
            return;
        };
        if let Err(err) = std::fs::remove_file(path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!(
                "{VENUE}: WARNING: could not remove the saved REST hold {}: {err}",
                path.display()
            );
        }
    }
}

/// The wait after the `unhinted`-th startup 429 in a row (from 0) without a
/// usable `Retry-After`: 30 s, 60 s, 120 s, ... up to [`MAX_HOLD`].
fn startup_backoff(unhinted: u32) -> Duration {
    STARTUP_BACKOFF
        .saturating_mul(1u32.checked_shl(unhinted).unwrap_or(u32::MAX))
        .min(MAX_HOLD)
}

/// Fetch the market list with `fetch`, waiting out a hold `saved` from an
/// earlier run first, and every 429 after, then asking again, for as long
/// as it takes. Another failure ends startup, as before. `wall_ns` reads
/// Unix nanoseconds; the waits run on tokio's clock.
pub(super) async fn fetch_markets<T, F>(
    mut fetch: impl FnMut() -> F,
    saved: &SavedHold,
    wall_ns: impl Fn() -> i64,
) -> Result<T, String>
where
    F: Future<Output = Result<T, FetchError>>,
{
    let left = saved.remaining(wall_ns());
    let mut until_ns = wall_ns().saturating_add(nanos(left));
    if !left.is_zero() {
        eprintln!(
            "{VENUE}: a saved REST hold has {:.1}s left; asking for the market list once it ends",
            left.as_secs_f64()
        );
    }
    let mut unhinted = 0;
    loop {
        let wait = until_ns.saturating_sub(wall_ns());
        if wait > 0 {
            sleep(Duration::from_nanos(u64::try_from(wait).unwrap_or(0))).await;
        }
        match fetch().await {
            Ok(found) => {
                saved.clear();
                return Ok(found);
            }
            Err(FetchError::RateLimited {
                retry_after,
                message,
            }) => {
                let now_ns = wall_ns();
                let asked = retry_after
                    .as_deref()
                    .and_then(|raw| parse_retry_after(raw, now_ns));
                let hold = if asked.is_some() {
                    unhinted = 0;
                    hold_for(asked, STARTUP_BACKOFF)
                } else {
                    unhinted += 1;
                    hold_for(None, startup_backoff(unhinted - 1))
                };
                until_ns = now_ns.saturating_add(nanos(hold.wait));
                saved.save(until_ns);
                eprintln!(
                    "{VENUE}: the market list answered 429 with Retry-After {}; {} before asking again: {message}",
                    retry_after
                        .as_deref()
                        .map_or("missing".to_owned(), |raw| format!("{raw:?}")),
                    hold.describe()
                );
            }
            Err(FetchError::Failed(message)) => return Err(message),
        }
    }
}

fn nanos(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[path = "rest_hold_tests.rs"]
mod tests;
