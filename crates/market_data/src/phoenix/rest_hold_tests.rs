use super::*;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

const NS: i64 = 1_000_000_000;
/// 09:00 UTC on 2026-12-19, Unix seconds: a whole second, so an HTTP date
/// names an exact offset from it.
const NINE: i64 = 1_797_670_800;

#[test]
fn retry_after_reads_seconds_and_http_dates() {
    let now = NINE * NS;
    let secs = Duration::from_secs;
    assert_eq!(parse_retry_after("90", now), Some(secs(90)));
    assert_eq!(parse_retry_after(" 90 ", now), Some(secs(90)));
    assert_eq!(parse_retry_after("0", now), Some(Duration::ZERO));
    assert_eq!(
        parse_retry_after("99999999999999999999999", now),
        Some(Duration::MAX)
    );
    // 2026-12-19 09:01:30 UTC in each HTTP date form.
    for date in [
        "Sat, 19 Dec 2026 09:01:30 GMT",
        "Saturday, 19-Dec-26 09:01:30 GMT",
        "Sat Dec 19 09:01:30 2026",
    ] {
        assert_eq!(parse_retry_after(date, now), Some(secs(90)), "{date}");
    }
    assert_eq!(
        parse_retry_after("Sat Dec  5 09:01:30 2026", now),
        Some(Duration::ZERO),
        "a past date (asctime pads the day with a space)"
    );
    for bad in [
        "",
        "soon",
        "-5",
        "1.5",
        "+90",
        "90s",
        "Sat, 19 Dec 2026 09:01:30 PST",
    ] {
        assert_eq!(parse_retry_after(bad, now), None, "{bad:?}");
    }
}

#[test]
fn a_hold_is_floored_capped_or_defaulted() {
    let secs = Duration::from_secs;
    let hold = |asked: Option<u64>| hold_for(asked.map(secs), secs(30));
    assert_eq!(
        hold(Some(90)),
        Hold {
            wait: secs(90),
            capped_from: None
        }
    );
    assert_eq!(
        hold(None),
        Hold {
            wait: secs(30),
            capped_from: None
        }
    );
    assert_eq!(
        hold(Some(0)),
        Hold {
            wait: MIN_HOLD,
            capped_from: None
        }
    );
    assert_eq!(
        hold(Some(7_200)),
        Hold {
            wait: MAX_HOLD,
            capped_from: Some(secs(7_200))
        }
    );
    assert_eq!(
        hold(Some(900)).capped_from,
        None,
        "the cap itself is honoured"
    );
    assert_eq!(
        hold(Some(7_200)).describe(),
        "waiting 900.0s, capped from the 7200.0s asked, so the next request goes early"
    );
    let backoffs: Vec<u64> = (0..8).map(|n| startup_backoff(n).as_secs()).collect();
    assert_eq!(backoffs, [30, 60, 120, 240, 480, 900, 900, 900]);
    assert_eq!(startup_backoff(u32::MAX), MAX_HOLD);
}

/// A 429 answer from the fake market list, with this `Retry-After`.
fn limited(retry_after: Option<&str>) -> Result<&'static str, FetchError> {
    Err(FetchError::RateLimited {
        retry_after: retry_after.map(str::to_owned),
        message: "HTTP 429".to_owned(),
    })
}

/// When each request came, from the test's start.
type Asked = Arc<Mutex<Vec<Duration>>>;

/// A fake market list answering `answers` in turn, and the times it was
/// asked, from `origin`.
fn market_list(
    origin: Instant,
    answers: Vec<Result<&'static str, FetchError>>,
) -> (
    impl FnMut() -> std::future::Ready<Result<&'static str, FetchError>>,
    Asked,
) {
    let asked = Asked::default();
    let log = Arc::clone(&asked);
    let mut answers = answers.into_iter();
    let fetch = move || {
        log.lock().unwrap().push(origin.elapsed());
        std::future::ready(answers.next().expect("no more answers"))
    };
    (fetch, asked)
}

/// A wall clock reading 09:00 UTC now and running with tokio's clock.
fn wall(origin: Instant) -> impl Fn() -> i64 + Copy {
    move || NINE * NS + i64::try_from(origin.elapsed().as_nanos()).unwrap()
}

fn secs(seconds: &[u64]) -> Vec<Duration> {
    seconds.iter().map(|&s| Duration::from_secs(s)).collect()
}

fn hold_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("phoenix_rest_hold_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A 429 with `Retry-After: 90` asks nothing for 90 s, then asks again,
/// and that answer completes startup. The hold is saved while it lasts and
/// removed after.
#[tokio::test(start_paused = true)]
async fn a_startup_429_waits_its_retry_after() {
    let origin = Instant::now();
    let dir = hold_dir("wait");
    let saved = SavedHold::at(&dir);
    let (fetch, asked) = market_list(origin, vec![limited(Some("90")), Ok("markets")]);
    let task = tokio::spawn({
        let saved = saved.clone();
        async move { fetch_markets(fetch, &saved, wall(origin)).await }
    });
    tokio::time::sleep(Duration::from_millis(89_999)).await;
    assert_eq!(
        *asked.lock().unwrap(),
        secs(&[0]),
        "nothing asked before 90 s"
    );
    let file = std::fs::read_to_string(dir.join(HOLD_FILE)).unwrap();
    assert_eq!(file.trim(), (NINE * NS + 90 * NS).to_string());
    assert_eq!(task.await.unwrap(), Ok("markets"));
    assert_eq!(*asked.lock().unwrap(), secs(&[0, 90]));
    assert!(!dir.join(HOLD_FILE).exists(), "removed once the list came");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A recorder restarted 10 s into a 90 s hold (a crash, a deploy) reads
/// the saved hold and asks nothing until it ends; the answer then completes
/// startup.
#[tokio::test(start_paused = true)]
async fn a_restart_mid_hold_does_not_ask_early() {
    let origin = Instant::now();
    let dir = hold_dir("restart");
    let (fetch, first_run) = market_list(origin, vec![limited(Some("90")), Ok("markets")]);
    let killed = tokio::time::timeout(
        Duration::from_secs(10),
        fetch_markets(fetch, &SavedHold::at(&dir), wall(origin)),
    )
    .await;
    assert!(killed.is_err(), "still holding at 10 s");
    assert_eq!(*first_run.lock().unwrap(), secs(&[0]));

    let (fetch, second_run) = market_list(origin, vec![Ok("markets")]);
    let found = fetch_markets(fetch, &SavedHold::at(&dir), wall(origin)).await;
    assert_eq!(found, Ok("markets"));
    assert_eq!(
        *second_run.lock().unwrap(),
        secs(&[90]),
        "the restarted run's first request waits for the saved hold"
    );
    assert!(!dir.join(HOLD_FILE).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A missing or unreadable `Retry-After` waits 30 s, doubling while they
/// come in a row; a date waits until it; a delay past the cap waits the
/// cap (15 minutes); `0` waits the 1 s floor. Then the list completes
/// startup.
#[tokio::test(start_paused = true)]
async fn missing_invalid_dated_and_long_retry_after_at_startup() {
    let origin = Instant::now();
    // Asked at 210 s; the date is 45 s after that.
    let date = "Sat, 19 Dec 2026 09:04:15 GMT";
    let (fetch, asked) = market_list(
        origin,
        vec![
            limited(None),
            limited(None),
            limited(Some("soon")),
            limited(Some(date)),
            limited(Some("7200")),
            limited(Some("0")),
            limited(None),
            Ok("markets"),
        ],
    );
    let found = fetch_markets(fetch, &SavedHold::nowhere(), wall(origin)).await;
    assert_eq!(found, Ok("markets"));
    assert_eq!(
        *asked.lock().unwrap(),
        secs(&[0, 30, 90, 210, 255, 1_155, 1_156, 1_186])
    );
}

/// Another failure ends startup as before, with the venue's text.
#[tokio::test(start_paused = true)]
async fn another_failure_still_ends_startup() {
    let origin = Instant::now();
    let (fetch, asked) = market_list(
        origin,
        vec![
            limited(Some("5")),
            Err(FetchError::Failed("HTTP 500".to_owned())),
        ],
    );
    let found = fetch_markets(fetch, &SavedHold::nowhere(), wall(origin)).await;
    assert_eq!(found, Err("HTTP 500".to_owned()));
    assert_eq!(*asked.lock().unwrap(), secs(&[0, 5]));
}

/// A saved hold too far ahead waits the cap; a file that is not a time is
/// ignored; a hold that cannot be saved is still waited out in memory.
#[tokio::test(start_paused = true)]
async fn a_saved_hold_is_capped_ignored_when_unreadable_and_kept_in_memory() {
    let now = NINE * NS;
    let dir = hold_dir("odd");
    std::fs::create_dir_all(&dir).unwrap();
    let saved = SavedHold::at(&dir);
    saved.save(now + 10 * 3_600 * NS);
    assert_eq!(saved.remaining(now), MAX_HOLD);
    saved.save(now - NS);
    assert_eq!(saved.remaining(now), Duration::ZERO);
    std::fs::write(dir.join(HOLD_FILE), "soon\n").unwrap();
    assert_eq!(saved.remaining(now), Duration::ZERO);
    assert_eq!(SavedHold::nowhere().remaining(now), Duration::ZERO);

    // The venue directory is a regular file: nothing can be saved there.
    let blocked = dir.join("blocked");
    std::fs::write(&blocked, "").unwrap();
    let unsaved = SavedHold::at(&blocked);
    let origin = Instant::now();
    let (fetch, asked) = market_list(origin, vec![limited(Some("90")), Ok("markets")]);
    assert_eq!(
        fetch_markets(fetch, &unsaved, wall(origin)).await,
        Ok("markets")
    );
    assert_eq!(*asked.lock().unwrap(), secs(&[0, 90]));
    let _ = std::fs::remove_dir_all(&dir);
}
