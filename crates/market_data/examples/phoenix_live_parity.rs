//! Check that the Phoenix recorder's live NATS stream is the stream replay
//! builds from its archive.
//!
//! ```sh
//! # While the recorder runs with MARKET_DATA_NATS_URL set, save every
//! # envelope on md.phoenix.> for 20 minutes:
//! cargo run --release -p monte-market-data --example phoenix_live_parity -- \
//!     tap 127.0.0.1:4222 1200 phoenix.tap
//! # Afterwards, compare a window inside the tap with replay of the archive:
//! cargo run --release -p monte-market-data --example phoenix_live_parity -- \
//!     compare phoenix.tap /path/to/market_data <window_start_ns> <window_end_ns>
//! ```
//!
//! `tap` subscribes to a subject (default `md.phoenix.>`) and writes each
//! message as one record: tap receive time in Unix ns (u64, big endian),
//! subject length (u16), subject, payload length (u32), payload.
//!
//! `compare` decodes every tapped envelope with the live consumer
//! (`parse_market_data_envelope`, the call a strategy's feed makes) and
//! replays each market under `<market_data_root>/phoenix/events` with
//! `HistoricalMarketDataReader`. Packets are matched by recorder receive time:
//! one socket read is one receive time, one envelope and one replay packet.
//! Only packets received in `[window_start_ns, window_end_ns)` are compared.
//!
//! - **Packets** are compared whole, with replay's venue time left out: the
//!   live stream carries none on its updates, because Phoenix is not
//!   sequence gated.
//! - **Venue time** is checked on its own: each envelope's `event_ts_ns` must
//!   be the venue time of its replay packet's last update (receive time for
//!   an empty book the recorder made), every replayed venue time must be whole
//!   seconds, and no live update may carry one.
//! - **Sequences** are checked over the whole tap: `publisher_sequence` must
//!   be contiguous per market within a publisher session, a new session (a
//!   recorder restart) must start at 0 and is reported, not counted as a gap,
//!   and each archived row's `sequenceNumber` must be its envelope's. Live
//!   order is session by session, then by sequence.
//! - **Markets** are every market with a packet received in the window, in
//!   the tap or in the archive (an archived row). A market on one side only
//!   fails, and so does a market with no packet compared, or a run with
//!   none compared at all (a wrong window, root or tap). Archive folders
//!   with no row in the window are listed and left out.
//! - **Empty books** are told apart by the archive, never by what live
//!   shows: (a) an empty book the recorder made (a stale book, or a trade
//!   before any image) is an archived row with slot 0 and a null
//!   `slotIndex`; (b) a venue image recorded empty (crossed, or a level
//!   refused) is an archived row with the venue's slot. Both are published,
//!   so both must be in live. (c) Replay's own unseed at a hole between
//!   segments has no archived row, and its receive time is where a
//!   segment's file name says it stops (or, for a segment left unfinalized,
//!   where the next one starts), as replay decides it. Only (c) is excused,
//!   and only there; any other replay packet with no archived row fails.
//! - **After a crash** the restarted recorder names the killed segment for
//!   its last readable row, so replay's unseed (c) has that row's receive
//!   time and joins its packet. Such a packet is compared without its
//!   trailing empty book, which is counted as (c). Replay is left as it is.
//! - **Excluded:** messages on other subjects (such as
//!   `md.phoenix.instruments`), envelopes without a packet (heartbeats), and
//!   funding, which is not published.
//! - **Reported, not failed:** replay packets received before the tap's
//!   first envelope or after its last (any market's), and the unseeds (c).
//!
//! It also prints socket read to publish, and tap minus publish, per market.
//! The exit status is non-zero when any packet, venue time, order or
//! sequence check fails, a packet is on one side only, a market is on one
//! side only, or nothing (or nothing of one market) was compared.
//!
//! The checks' logic has unit tests:
//! `cargo test -p monte-market-data --example phoenix_live_parity`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use apache_avro::Reader;
use apache_avro::types::Value;
use monte_core::InstrumentId;
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_market_data::avro_files::parse_avro_file_name;
use monte_market_data::live_consume::{NatsClient, parse_market_data_envelope};
use monte_market_data::replay::HistoricalMarketDataReader;

const USAGE: &str = "usage:
  phoenix_live_parity tap <host:port> <seconds> <out-file> [subject]
  phoenix_live_parity compare <tap-file> <market_data_root> <window_start_ns> <window_end_ns>";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("tap") if (4..=5).contains(&args.len()) => {
            let subject = args.get(4).map_or("md.phoenix.>", String::as_str);
            tap(&args[1], args[2].parse()?, Path::new(&args[3]), subject)
        }
        Some("compare") if args.len() == 5 => {
            let failures = compare(
                Path::new(&args[1]),
                Path::new(&args[2]),
                (args[3].parse()?, args[4].parse()?),
            )?;
            if failures > 0 {
                bail!("{failures} failed checks");
            }
            Ok(())
        }
        _ => bail!("{USAGE}"),
    }
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as u64)
}

fn tap(addr: &str, seconds: u64, out: &Path, subject: &str) -> Result<()> {
    let mut client = NatsClient::connect(addr, "phoenix_live_parity", &[subject.to_owned()])?;
    let mut file = std::io::BufWriter::new(
        std::fs::File::create(out).with_context(|| out.display().to_string())?,
    );
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut counts: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    while Instant::now() < deadline {
        let Some(message) = client.next_message_timeout(Duration::from_secs(1))? else {
            continue;
        };
        let tapped_ns = now_ns();
        file.write_all(&tapped_ns.to_be_bytes())?;
        file.write_all(&u16::try_from(message.subject.len())?.to_be_bytes())?;
        file.write_all(message.subject.as_bytes())?;
        file.write_all(&u32::try_from(message.payload.len())?.to_be_bytes())?;
        file.write_all(&message.payload)?;
        let count = counts.entry(message.subject).or_default();
        count.0 += 1;
        count.1 += message.payload.len();
    }
    file.flush()?;
    for (subject, (messages, bytes)) in &counts {
        eprintln!("{subject}\t{messages} messages\t{bytes} bytes");
    }
    eprintln!(
        "total\t{} messages",
        counts.values().map(|count| count.0).sum::<usize>()
    );
    Ok(())
}

struct Tapped {
    tapped_ns: u64,
    subject: String,
    payload: Vec<u8>,
}

fn read_tap(path: &Path) -> Result<Vec<Tapped>> {
    let bytes = std::fs::read(path).with_context(|| path.display().to_string())?;
    let take = |at: &mut usize, len: usize| -> Result<&[u8]> {
        let Some(slice) = bytes.get(*at..*at + len) else {
            bail!("tap truncated at byte {at}");
        };
        *at += len;
        Ok(slice)
    };
    let mut records = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let tapped_ns = u64::from_be_bytes(take(&mut at, 8)?.try_into()?);
        let subject_len = u16::from_be_bytes(take(&mut at, 2)?.try_into()?);
        let subject = std::str::from_utf8(take(&mut at, subject_len.into())?)?.to_owned();
        let payload_len = u32::from_be_bytes(take(&mut at, 4)?.try_into()?);
        let payload = take(&mut at, payload_len as usize)?.to_vec();
        records.push(Tapped {
            tapped_ns,
            subject,
            payload,
        });
    }
    Ok(records)
}

/// One market's envelopes from the tap.
#[derive(Default)]
struct LiveMarket {
    /// Receive time -> ((publisher session, publisher sequence), envelope
    /// venue time, packet), in the window. Sessions are numbered in the order
    /// the tap first saw them: a recorder restart starts a new session whose
    /// sequence begins again at 0.
    packets: BTreeMap<u64, ((usize, u64), Option<u64>, MarketDataPacket)>,
    /// (publisher session, publisher sequence) in tap order, over the whole tap.
    sequences: Vec<(usize, u64)>,
    sessions: BTreeSet<String>,
    session_order: Vec<String>,
    /// First and last receive time over the whole tap.
    span: Option<(u64, u64)>,
    duplicate_receive_times: usize,
    live_venue_times: usize,
    published_minus_received: Vec<i64>,
    tapped_minus_published: Vec<i64>,
}

#[derive(Debug, Default)]
struct Totals {
    markets: usize,
    compared: usize,
    mismatches: usize,
    live_only: usize,
    replay_only: usize,
    unexplained: usize,
    venue_time_problems: usize,
    order_problems: usize,
    sequence_gaps: usize,
    row_sequence_problems: usize,
    /// Markets in the tap or in the archive, not both.
    one_sided_markets: usize,
    /// Markets on both sides with no packet compared.
    markets_none_compared: usize,
}

impl Totals {
    fn add(&mut self, check: &MarketCheck) {
        self.compared += check.compared;
        self.mismatches += check.mismatches + check.duplicate_receive_times;
        self.live_only += check.live_only;
        self.replay_only += check.replay_only;
        self.unexplained += check.unexplained;
        self.venue_time_problems += check.venue_time_problems;
        self.order_problems += usize::from(!check.order_same);
        self.row_sequence_problems += check.row_sequence_problems;
        self.markets_none_compared += usize::from(check.compared == 0);
    }

    fn failures(&self) -> usize {
        self.mismatches
            + self.live_only
            + self.replay_only
            + self.unexplained
            + self.venue_time_problems
            + self.order_problems
            + self.sequence_gaps
            + self.row_sequence_problems
            + self.one_sided_markets
            + self.markets_none_compared
            + usize::from(self.compared == 0)
    }
}

/// One market's archive: its rows and its segments' file names.
#[derive(Debug, Default)]
struct ArchiveMarket {
    rows: Vec<ArchivedRow>,
    /// (start, stop) of every segment file, from its name; no stop for a
    /// segment left unfinalized.
    segments: Vec<(i64, Option<i64>)>,
}

/// One archived events row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ArchivedRow {
    received: u64,
    sequence: i64,
    /// A `Snapshot` row with no level on either side.
    empty_book: bool,
    /// Slot 0 and a null `slotIndex`: a row the recorder made (an empty
    /// book for a stale book, or for a trade before any image), not a venue
    /// event.
    recorder_made: bool,
}

/// Which sides a market with a packet in the window is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sides {
    Both,
    LiveOnly,
    ArchiveOnly,
}

/// Every market with a packet received in the window on either side (a live
/// packet, or an archived row), and which sides have one. Markets with
/// nothing in the window on either side are left out.
fn market_sides(
    live: &BTreeMap<String, usize>,
    archive: &BTreeMap<String, usize>,
) -> BTreeMap<String, Sides> {
    let has =
        |side: &BTreeMap<String, usize>, market: &str| side.get(market).is_some_and(|n| *n > 0);
    live.keys()
        .chain(archive.keys())
        .filter_map(|market| {
            let sides = match (has(live, market), has(archive, market)) {
                (true, true) => Sides::Both,
                (true, false) => Sides::LiveOnly,
                (false, true) => Sides::ArchiveOnly,
                (false, false) => return None,
            };
            Some((market.clone(), sides))
        })
        .collect()
}

/// Where replay unseeds a market's book at a hole between its segments,
/// from the file names alone, as replay decides it: a segment's stop, when
/// a later segment exists and none starts at or before that stop; for a
/// segment left unfinalized (no stop), where the next one starts. The
/// newest segment ends nothing.
fn unseed_stops(segments: &[(i64, Option<i64>)]) -> BTreeSet<u64> {
    segments
        .iter()
        .filter_map(|&(start, stop)| {
            let next = segments
                .iter()
                .map(|&(other, _)| other)
                .filter(|&other| other > start)
                .min()?;
            match stop {
                Some(stop) if next <= stop => None,
                Some(stop) => Some(stop),
                None => Some(next),
            }
        })
        .filter_map(|ns| u64::try_from(ns).ok())
        .collect()
}

fn compare(tap_path: &Path, root: &Path, window: (u64, u64)) -> Result<usize> {
    let (start, end) = window;
    let in_window = |ns: u64| ns >= start && ns < end;
    let tap = read_tap(tap_path)?;
    println!("tap records: {}", tap.len());
    if let (Some(first), Some(last)) = (tap.first(), tap.last()) {
        println!(
            "tap span: {} .. {} ns ({:.1} s)",
            first.tapped_ns,
            last.tapped_ns,
            (last.tapped_ns.saturating_sub(first.tapped_ns)) as f64 / 1e9
        );
    }
    println!("window: [{start}, {end})");

    let mut live: BTreeMap<String, LiveMarket> = BTreeMap::new();
    let mut excluded: BTreeMap<String, usize> = BTreeMap::new();
    let mut heartbeats = 0;
    for record in &tap {
        if !record.subject.starts_with("md.phoenix.") || !record.subject.ends_with(".default") {
            *excluded.entry(record.subject.clone()).or_default() += 1;
            continue;
        }
        let Some(envelope) = parse_market_data_envelope(&record.payload)
            .with_context(|| format!("decoding an envelope on {}", record.subject))?
        else {
            heartbeats += 1;
            continue;
        };
        let market = live
            .entry(envelope.meta.instrument.as_str().to_owned())
            .or_default();
        let sequence = envelope
            .meta
            .publisher_sequence
            .context("an envelope without publisher_sequence")?;
        let received = envelope
            .meta
            .received_ts_ns
            .context("an envelope without received_ts_ns")?;
        let session = envelope.meta.publisher_session_id.unwrap_or_default();
        let session_index = match market.session_order.iter().position(|s| *s == session) {
            Some(index) => index,
            None => {
                market.session_order.push(session.clone());
                market.session_order.len() - 1
            }
        };
        market.sessions.insert(session);
        let sequence = (session_index, sequence);
        market.sequences.push(sequence);
        market.span = Some(match market.span {
            Some((first, last)) => (first.min(received), last.max(received)),
            None => (received, received),
        });
        let Some(packet) = envelope.packet else {
            heartbeats += 1;
            continue;
        };
        market.live_venue_times += packet
            .updates()
            .iter()
            .filter(|update| update.header.venue_timestamp_ns.is_some())
            .count();
        if !in_window(received) {
            continue;
        }
        if let Some(published) = envelope.meta.published_ts_ns {
            market
                .published_minus_received
                .push(published as i64 - received as i64);
            market
                .tapped_minus_published
                .push(record.tapped_ns as i64 - published as i64);
        }
        let entry = (sequence, envelope.meta.event_ts_ns, packet);
        if market.packets.insert(received, entry).is_some() {
            market.duplicate_receive_times += 1;
        }
    }
    println!("envelopes without a packet (heartbeats): {heartbeats}");
    for (subject, count) in &excluded {
        println!("excluded subject {subject}: {count} messages");
    }

    let mut totals = Totals::default();
    println!("\n== publisher_sequence per market, whole tap");
    for (instrument, market) in &live {
        // Within a session the sequence must go up by one. A new session (a
        // recorder restart) must start at 0; it is reported, not a gap.
        let mut gaps = Vec::new();
        let mut restarts = Vec::new();
        for pair in market.sequences.windows(2) {
            let ((session_a, a), (session_b, b)) = (pair[0], pair[1]);
            if session_b != session_a {
                if b == 0 {
                    restarts.push(format!("{a}->new session"));
                } else {
                    gaps.push(format!("{a}->new session at {b}"));
                }
            } else if b != a + 1 {
                gaps.push(format!("{a}->{b}"));
            }
        }
        totals.sequence_gaps += gaps.len();
        println!(
            "{instrument}: envelopes={} sequences {}..{} gaps={} sessions={} restarts={} {}",
            market.sequences.len(),
            market
                .sequences
                .first()
                .map_or(0, |(_, sequence)| *sequence),
            market.sequences.last().map_or(0, |(_, sequence)| *sequence),
            gaps.len(),
            market.sessions.len(),
            restarts.len(),
            gaps.iter()
                .chain(&restarts)
                .take(5)
                .cloned()
                .collect::<Vec<_>>()
                .join(" ")
        );
    }

    let events = root.join("phoenix/events");
    let mut archive: BTreeMap<String, (PathBuf, ArchiveMarket)> = BTreeMap::new();
    match std::fs::read_dir(&events) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                let market = read_archive(&path)?;
                archive.insert(format!("PHOENIX.{name}"), (path, market));
            }
        }
        Err(err) => println!("\nno archive at {}: {err}", events.display()),
    }
    println!("\n== live against replay, received in the window");
    let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf()))?;
    totals = compare_markets(&live, &archive, window, totals, |instrument| {
        reader.load_packets(instrument, start.saturating_sub(1), end)
    })?;
    println!(
        "\nTOTAL markets={} compared={} mismatches={} live_only={} replay_only={} unexplained_replay={} venue_time_problems={} order_problems={} sequence_gaps={} row_sequence_problems={} one_sided_markets={} markets_none_compared={}",
        totals.markets,
        totals.compared,
        totals.mismatches,
        totals.live_only,
        totals.replay_only,
        totals.unexplained,
        totals.venue_time_problems,
        totals.order_problems,
        totals.sequence_gaps,
        totals.row_sequence_problems,
        totals.one_sided_markets,
        totals.markets_none_compared
    );
    if totals.compared == 0 {
        println!("FAIL: no packet compared (check the window, the root and the tap)");
    }

    println!("\n== delays in the window (ms)");
    let (mut all_publish, mut all_tap) = (Vec::new(), Vec::new());
    for (instrument, market) in &live {
        println!(
            "{}",
            summary(
                &format!("{instrument} socket read to publish"),
                market.published_minus_received.clone()
            )
        );
        println!(
            "{}",
            summary(
                &format!("{instrument} publish to tap"),
                market.tapped_minus_published.clone()
            )
        );
        all_publish.extend(&market.published_minus_received);
        all_tap.extend(&market.tapped_minus_published);
    }
    println!("{}", summary("ALL socket read to publish", all_publish));
    println!("{}", summary("ALL publish to tap", all_tap));
    Ok(totals.failures())
}

/// Compare every market with a packet in the window, on either side; a
/// market on one side only is reported and counted. `replay` loads one
/// market's replay packets.
fn compare_markets(
    live: &BTreeMap<String, LiveMarket>,
    archive: &BTreeMap<String, (PathBuf, ArchiveMarket)>,
    (start, end): (u64, u64),
    mut totals: Totals,
    replay: impl Fn(&InstrumentId) -> Result<Vec<MarketDataPacket>>,
) -> Result<Totals> {
    let in_window = |ns: u64| ns >= start && ns < end;
    let live_counts = live
        .iter()
        .map(|(instrument, market)| (instrument.clone(), market.packets.len()))
        .collect();
    let archive_counts = archive
        .iter()
        .map(|(instrument, (_, market))| {
            let rows = market.rows.iter().filter(|row| in_window(row.received));
            (instrument.clone(), rows.count())
        })
        .collect();
    let sides = market_sides(&live_counts, &archive_counts);
    let idle: Vec<&str> = archive
        .keys()
        .filter(|instrument| !sides.contains_key(*instrument))
        .map(String::as_str)
        .collect();
    if !idle.is_empty() {
        println!(
            "archive markets with no row in the window, left out: {}",
            idle.join(" ")
        );
    }
    // Replay packets before the tap's first envelope or after its last, of
    // any market, are packets the tap could not have seen.
    let tap_span = live
        .values()
        .filter_map(|market| market.span)
        .reduce(|(a, b), (c, d)| (a.min(c), b.max(d)));
    totals.markets = sides.len();
    for (instrument, sides) in &sides {
        match sides {
            Sides::LiveOnly => {
                totals.one_sided_markets += 1;
                println!(
                    "{instrument}: FAIL only in the live stream: {} packets in the window, no archived row",
                    live_counts[instrument]
                );
            }
            Sides::ArchiveOnly => {
                totals.one_sided_markets += 1;
                println!(
                    "{instrument}: FAIL only in the archive: {} rows in the window, no live packet",
                    archive_counts[instrument]
                );
            }
            Sides::Both => {
                let (_, market) = &archive[instrument];
                let id = InstrumentId::from(instrument.as_str());
                let check = check_market(
                    &live[instrument],
                    replay(&id)?,
                    market,
                    (start, end),
                    tap_span,
                );
                for note in &check.notes {
                    println!("{instrument}: {note}");
                }
                println!("{instrument}: {}", check.line());
                totals.add(&check);
            }
        }
    }
    Ok(totals)
}

/// What one market's comparison found.
#[derive(Debug, Default)]
struct MarketCheck {
    live: usize,
    replay: usize,
    compared: usize,
    mismatches: usize,
    live_only: usize,
    /// Replay packets inside the tap's span that live does not have.
    replay_only: usize,
    /// Replay packets before the tap's first envelope or after its last.
    outside_span: usize,
    /// (c) Empty books replay made at a hole between segments.
    outage_unseeds: usize,
    /// Of those, the ones in the same packet as a segment's last row.
    merged_unseeds: usize,
    /// (a) Archived empty books the recorder made, as rows.
    recorder_empty_books: usize,
    /// (b) Archived venue images recorded empty, as rows.
    venue_empty_books: usize,
    /// Replay packets no archived row and no hole explains.
    unexplained: usize,
    /// Live packets that are an empty book.
    live_empty_books: usize,
    venue_time_problems: usize,
    duplicate_receive_times: usize,
    order_same: bool,
    archived_rows: usize,
    /// Receive times with an archived row: one replay packet each.
    archived_reads: usize,
    row_sequence_problems: usize,
    /// Details to print, a few per kind.
    notes: Vec<String>,
}

impl MarketCheck {
    fn line(&self) -> String {
        format!(
            "live={} replay={} compared={}{} mismatches={} live_only={} replay_only={} (outside the tap's span {}) outage_unseeds={} (in a row's packet {}) recorder_empty_books={} venue_empty_books={} live_empty_books={} unexplained_replay={} venue_time_problems={} duplicate_receive_times={} order_same={} archived_rows={} (reads {}) row_sequence_problems={}",
            self.live,
            self.replay,
            self.compared,
            if self.compared == 0 {
                " FAIL none compared"
            } else {
                ""
            },
            self.mismatches,
            self.live_only,
            self.replay_only,
            self.outside_span,
            self.outage_unseeds,
            self.merged_unseeds,
            self.recorder_empty_books,
            self.venue_empty_books,
            self.live_empty_books,
            self.unexplained,
            self.venue_time_problems,
            self.duplicate_receive_times,
            self.order_same,
            self.archived_rows,
            self.archived_reads,
            self.row_sequence_problems,
        )
    }

    fn note(&mut self, count: usize, text: impl FnOnce() -> String) {
        if count <= 3 {
            self.notes.push(text());
        }
    }
}

/// Compare one market's live packets in the window with its replay packets
/// (`replayed`, as replay loads them), using its archive to tell replay's
/// own unseeds from recorded rows.
fn check_market(
    market: &LiveMarket,
    replayed: Vec<MarketDataPacket>,
    archive: &ArchiveMarket,
    (start, end): (u64, u64),
    tap_span: Option<(u64, u64)>,
) -> MarketCheck {
    let in_window = |ns: u64| ns >= start && ns < end;
    let mut check = MarketCheck {
        live: market.packets.len(),
        duplicate_receive_times: market.duplicate_receive_times,
        ..MarketCheck::default()
    };
    let mut rows_at: BTreeMap<u64, Vec<&ArchivedRow>> = BTreeMap::new();
    for row in archive.rows.iter().filter(|row| in_window(row.received)) {
        rows_at.entry(row.received).or_default().push(row);
    }
    check.archived_rows = rows_at.values().map(Vec::len).sum();
    check.archived_reads = rows_at.len();
    // The kinds of recorded empty book, by archived row: such a row can
    // share its read's packet with other rows (a trade before any image
    // follows an empty book the recorder made in the same read).
    for row in rows_at.values().flatten().filter(|row| row.empty_book) {
        if row.recorder_made {
            check.recorder_empty_books += 1;
        } else {
            check.venue_empty_books += 1;
        }
    }
    let holes = unseed_stops(&archive.segments);

    // Receive time -> (replay packet without venue time, its envelope venue time).
    let mut replay: BTreeMap<u64, (MarketDataPacket, u64)> = BTreeMap::new();
    for packet in replayed {
        let received = packet.timestamp();
        if !in_window(received) {
            continue;
        }
        let mut updates = packet.into_updates();
        let at_hole = holes.contains(&received);
        if !rows_at.contains_key(&received) {
            // No archived row: only replay's own unseed at a hole may be here.
            if at_hole && is_empty_book(&updates) {
                check.outage_unseeds += 1;
            } else {
                check.unexplained += 1;
                check.note(check.unexplained, || {
                    format!("FAIL replay packet with no archived row, received {received}, at a hole {at_hole}")
                });
            }
            continue;
        }
        if at_hole {
            // A segment named for its last row (finalized after a crash):
            // replay's unseed is in that row's packet, last.
            if updates.last().is_some_and(is_empty_snapshot) {
                updates.pop();
                check.outage_unseeds += 1;
                check.merged_unseeds += 1;
            } else {
                check.unexplained += 1;
                check.note(check.unexplained, || {
                    format!("FAIL no unseed in the packet at a hole, received {received}")
                });
            }
            if updates.is_empty() {
                continue;
            }
        }
        let last = updates.last().map(|update| {
            update
                .header
                .venue_timestamp_ns
                .unwrap_or(update.header.timestamp_ns)
        });
        for update in &mut updates {
            match update.header.venue_timestamp_ns.take() {
                Some(venue) if venue % 1_000_000_000 == 0 => {}
                Some(_) => check.venue_time_problems += 1,
                // Only an empty book the recorder made has none.
                None => {
                    if !is_empty_snapshot(update) {
                        check.venue_time_problems += 1;
                    }
                }
            }
        }
        replay.insert(
            received,
            (MarketDataPacket::new(updates), last.unwrap_or(received)),
        );
    }
    check.replay = replay.len();

    for (received, ((_, sequence), venue, live_packet)) in &market.packets {
        if is_empty_book(live_packet.updates()) {
            check.live_empty_books += 1;
        }
        let Some((replayed, replay_venue)) = replay.get(received) else {
            check.live_only += 1;
            check.note(check.live_only, || {
                format!("live only, sequence {sequence}, received {received}")
            });
            continue;
        };
        check.compared += 1;
        if live_packet != replayed {
            check.mismatches += 1;
            check.note(check.mismatches, || {
                format!("MISMATCH sequence {sequence}, received {received}\n  live   {live_packet:?}\n  replay {replayed:?}")
            });
        }
        if *venue != Some(*replay_venue) {
            check.venue_time_problems += 1;
            check.note(check.venue_time_problems, || {
                format!("venue time sequence {sequence}: envelope {venue:?}, replay {replay_venue}")
            });
        }
    }
    check.venue_time_problems += market.live_venue_times;
    for received in replay.keys() {
        if market.packets.contains_key(received) {
            continue;
        }
        if tap_span.is_some_and(|(a, b)| *received >= a && *received <= b) {
            check.replay_only += 1;
            check.note(check.replay_only, || {
                format!("replay only, received {received}")
            });
        } else {
            check.outside_span += 1;
        }
    }
    let live_order: Vec<u64> = {
        let mut by_sequence: Vec<((usize, u64), u64)> = market
            .packets
            .iter()
            .filter(|(received, _)| replay.contains_key(received))
            .map(|(received, (sequence, _, _))| (*sequence, *received))
            .collect();
        by_sequence.sort_unstable();
        by_sequence
            .into_iter()
            .map(|(_, received)| received)
            .collect()
    };
    let replay_order: Vec<u64> = replay
        .keys()
        .filter(|received| market.packets.contains_key(received))
        .copied()
        .collect();
    check.order_same = live_order == replay_order;

    // Each archived row's sequence number is its envelope's.
    check.row_sequence_problems = market
        .packets
        .iter()
        .filter(|(received, ((_, sequence), _, _))| {
            rows_at
                .get(received)
                .is_some_and(|rows| rows.iter().any(|row| row.sequence != *sequence as i64))
        })
        .count();
    check
}

fn is_empty_snapshot(update: &MarketDataUpdate) -> bool {
    update
        .as_book_snapshot()
        .is_some_and(|book| book.bids.is_empty() && book.asks.is_empty())
}

fn is_empty_book(updates: &[MarketDataUpdate]) -> bool {
    !updates.is_empty() && updates.iter().all(is_empty_snapshot)
}

/// Every archived row of one market, and its segments' file names.
fn read_archive(market_dir: &Path) -> Result<ArchiveMarket> {
    let mut files = Vec::new();
    collect_avro(market_dir, &mut files)?;
    files.sort();
    let mut market = ArchiveMarket::default();
    for file in files {
        if let Some(window) = parse_avro_file_name(&file) {
            market.segments.push((window.start_ns, window.stop_ns));
        }
        let opened = std::fs::File::open(&file).with_context(|| file.display().to_string())?;
        for value in Reader::new(opened)? {
            let value = value?;
            let snapshot =
                matches!(field(&value, "eventType")?, Value::Enum(_, kind) if kind == "Snapshot");
            let empty_book = snapshot && {
                let Value::Record(payload) = unwrap_union(field(&value, "payload")?) else {
                    bail!("payload is not a record");
                };
                payload.iter().all(|(name, levels)| {
                    !matches!(name.as_str(), "bids" | "asks")
                        || matches!(levels, Value::Array(levels) if levels.is_empty())
                })
            };
            market.rows.push(ArchivedRow {
                received: u64::try_from(long(field(&value, "receivedTimestampNs")?)?)?,
                sequence: long(field(&value, "sequenceNumber")?)?,
                empty_book,
                recorder_made: long(field(&value, "slot")?)? == 0
                    && matches!(unwrap_union(field(&value, "slotIndex")?), Value::Null),
            });
        }
    }
    Ok(market)
}

fn unwrap_union(value: &Value) -> &Value {
    match value {
        Value::Union(_, inner) => inner,
        other => other,
    }
}

fn collect_avro(dir: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(dir).with_context(|| dir.display().to_string())? {
        let path = entry?.path();
        if path.is_dir() {
            collect_avro(&path, files)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "avro")
        {
            files.push(path);
        }
    }
    Ok(())
}

fn field<'a>(record: &'a Value, name: &str) -> Result<&'a Value> {
    let Value::Record(fields) = record else {
        bail!("not a record: {record:?}");
    };
    fields
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
        .with_context(|| format!("no field {name}"))
}

fn long(value: &Value) -> Result<i64> {
    match value {
        Value::Long(long) => Ok(*long),
        Value::Int(int) => Ok(i64::from(*int)),
        other => bail!("not a long: {other:?}"),
    }
}

fn summary(label: &str, mut values: Vec<i64>) -> String {
    if values.is_empty() {
        return format!("{label}: n=0");
    }
    values.sort_unstable();
    let percentile = |p: f64| {
        let rank = ((p / 100.0) * values.len() as f64).ceil() as usize;
        values[rank.clamp(1, values.len()) - 1] as f64 / 1e6
    };
    format!(
        "{label}: n={} min={:.3} p50={:.3} p90={:.3} p99={:.3} max={:.3}",
        values.len(),
        values[0] as f64 / 1e6,
        percentile(50.0),
        percentile(90.0),
        percentile(99.0),
        *values.last().unwrap() as f64 / 1e6
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;
    use monte_engine::BookSnapshot;
    use monte_feed::{FeedBookLevel, TradeUpdate};

    const SOL: &str = "PHOENIX.SOLUSDCP";
    const BTC: &str = "PHOENIX.BTCUSDCP";
    const S: u64 = 1_000_000_000;
    const WINDOW: (u64, u64) = (100 * S, 200 * S);

    /// A book with one bid at `price`, as live publishes it (no venue time).
    fn book(received: u64, price: f64) -> MarketDataUpdate {
        let bids = [FeedBookLevel::aggregate(price, 1.0)];
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            received,
            SOL,
            bids,
            Vec::<FeedBookLevel>::new(),
        ))
    }

    fn empty(received: u64) -> MarketDataUpdate {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            received,
            SOL,
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ))
    }

    /// `update` as replay gives it, with the venue time of its row.
    fn at_venue(mut update: MarketDataUpdate, venue: u64) -> MarketDataUpdate {
        update.header.venue_timestamp_ns = Some(venue);
        update
    }

    /// Live packets as (receive time, updates, envelope venue time).
    fn live_market(packets: Vec<(u64, Vec<MarketDataUpdate>, Option<u64>)>) -> LiveMarket {
        let mut market = LiveMarket::default();
        for (n, (received, updates, venue)) in packets.into_iter().enumerate() {
            let sequence = (0, n as u64);
            market.sequences.push(sequence);
            market.span = Some(market.span.map_or((received, received), |(a, b)| {
                (a.min(received), b.max(received))
            }));
            let packet = MarketDataPacket::new(updates);
            market.packets.insert(received, (sequence, venue, packet));
        }
        market
    }

    fn row(received: u64, sequence: i64) -> ArchivedRow {
        ArchivedRow {
            received,
            sequence,
            empty_book: false,
            recorder_made: false,
        }
    }

    const R1: u64 = 120 * S + 200_000_000;
    const R2: u64 = 121 * S + 300_000_000;
    const R3: u64 = 122 * S + 400_000_000;

    /// SOL with three books received at R1..R3, the same on both sides, in
    /// one segment.
    fn sol() -> (LiveMarket, Vec<MarketDataPacket>, ArchiveMarket) {
        let live = live_market(vec![
            (R1, vec![book(R1, 1.0)], Some(120 * S)),
            (R2, vec![book(R2, 2.0)], Some(121 * S)),
            (R3, vec![book(R3, 3.0)], Some(122 * S)),
        ]);
        let replay = vec![
            MarketDataPacket::new(vec![at_venue(book(R1, 1.0), 120 * S)]),
            MarketDataPacket::new(vec![at_venue(book(R2, 2.0), 121 * S)]),
            MarketDataPacket::new(vec![at_venue(book(R3, 3.0), 122 * S)]),
        ];
        let archive = ArchiveMarket {
            rows: vec![row(R1, 0), row(R2, 1), row(R3, 2)],
            segments: vec![(90 * S as i64, None)],
        };
        (live, replay, archive)
    }

    fn check(
        live: &LiveMarket,
        replay: Vec<MarketDataPacket>,
        archive: &ArchiveMarket,
    ) -> MarketCheck {
        check_market(live, replay, archive, WINDOW, live.span)
    }

    fn failures(check: &MarketCheck) -> usize {
        let mut totals = Totals::default();
        totals.add(check);
        totals.failures()
    }

    /// Compare `live` and `archive` as `compare` does, each market's replay
    /// packets from `replays`.
    fn totals(
        live: Vec<(&str, LiveMarket)>,
        archive: Vec<(&str, ArchiveMarket)>,
        replays: Vec<(&str, Vec<MarketDataPacket>)>,
    ) -> Totals {
        let live = live
            .into_iter()
            .map(|(name, market)| (name.to_owned(), market))
            .collect();
        let archive = archive
            .into_iter()
            .map(|(name, market)| (name.to_owned(), (PathBuf::new(), market)))
            .collect();
        let replays: BTreeMap<String, Vec<MarketDataPacket>> = replays
            .into_iter()
            .map(|(name, packets)| (name.to_owned(), packets))
            .collect();
        compare_markets(&live, &archive, WINDOW, Totals::default(), |instrument| {
            Ok(replays[instrument.as_str()].clone())
        })
        .unwrap()
    }

    #[test]
    fn the_same_packets_on_both_sides_pass() {
        let (live, replay, archive) = sol();
        let check = check(&live, replay.clone(), &archive);
        assert_eq!(check.compared, 3, "{check:?}");
        assert_eq!(failures(&check), 0, "{check:?}");
        let totals = totals(vec![(SOL, live)], vec![(SOL, archive)], vec![(SOL, replay)]);
        assert_eq!(
            (totals.markets, totals.compared, totals.failures()),
            (1, 3, 0)
        );
    }

    #[test]
    fn markets_are_the_union_of_both_sides_in_the_window() {
        let live = BTreeMap::from([(SOL.to_owned(), 3), (BTC.to_owned(), 2)]);
        let archive = BTreeMap::from([
            (SOL.to_owned(), 3),
            ("PHOENIX.ETHUSDCP".to_owned(), 1),
            ("PHOENIX.ORCAUSDCP".to_owned(), 0),
        ]);
        let sides: Vec<_> = market_sides(&live, &archive).into_iter().collect();
        assert_eq!(
            sides,
            [
                (BTC.to_owned(), Sides::LiveOnly),
                ("PHOENIX.ETHUSDCP".to_owned(), Sides::ArchiveOnly),
                (SOL.to_owned(), Sides::Both),
            ]
        );
    }

    /// A market the tap has in the window and the archive does not (no
    /// folder, or no row in the window) fails, though every packet of the
    /// other markets matches.
    #[test]
    fn a_market_only_in_the_tap_fails() {
        let (live, replay, archive) = sol();
        let btc = live_market(vec![(R1, vec![book(R1, 9.0)], Some(120 * S))]);
        let totals = totals(
            vec![(SOL, live), (BTC, btc)],
            vec![(SOL, archive)],
            vec![(SOL, replay)],
        );
        assert_eq!(totals.one_sided_markets, 1, "{totals:?}");
        assert_eq!(totals.failures(), 1, "{totals:?}");
    }

    /// A market the archive has rows of in the window and the tap has no
    /// packet of fails. One whose rows are all outside the window is left
    /// out.
    #[test]
    fn a_market_only_in_the_archive_fails() {
        let (live, replay, archive) = sol();
        let btc = ArchiveMarket {
            rows: vec![row(R1, 0)],
            segments: vec![(90 * S as i64, None)],
        };
        let old = ArchiveMarket {
            rows: vec![row(50 * S, 0)],
            segments: vec![(40 * S as i64, Some(60 * S as i64))],
        };
        let totals = totals(
            vec![(SOL, live)],
            vec![(SOL, archive), (BTC, btc), ("PHOENIX.ETHUSDCP", old)],
            vec![(SOL, replay)],
        );
        assert_eq!(
            (totals.markets, totals.one_sided_markets),
            (2, 1),
            "{totals:?}"
        );
        assert_eq!(totals.failures(), 1, "{totals:?}");
    }

    /// A window with no packet on either side, or a wrong root (no archive)
    /// with an empty tap, compares nothing: that fails.
    #[test]
    fn nothing_compared_fails() {
        let totals = totals(vec![], vec![], vec![]);
        assert_eq!((totals.markets, totals.compared), (0, 0));
        assert_eq!(totals.failures(), 1);
    }

    /// A run's first trade follows an empty book the recorder made, in the
    /// same read: both rows share one packet, which is compared whole, and
    /// the empty book is counted as recorded by the recorder.
    #[test]
    fn a_recorder_empty_book_sharing_a_trades_packet_is_counted() {
        let (mut live, mut replay, mut archive) = sol();
        let trade =
            || MarketDataUpdate::trade_update(SOL, TradeUpdate::new(R2, Side::Buy, 2.0, 1.0));
        let packet = MarketDataPacket::new(vec![empty(R2), trade()]);
        live.packets.get_mut(&R2).unwrap().2 = packet;
        replay[1] = MarketDataPacket::new(vec![empty(R2), at_venue(trade(), 121 * S)]);
        archive.rows[1] = ArchivedRow {
            empty_book: true,
            recorder_made: true,
            ..row(R2, 1)
        };
        archive.rows.insert(2, row(R2, 1));
        let check = check(&live, replay, &archive);
        assert_eq!(
            (
                check.compared,
                check.recorder_empty_books,
                check.archived_reads
            ),
            (3, 1, 3),
            "{check:?}"
        );
        assert_eq!(failures(&check), 0, "{check:?}");
    }

    /// A market on both sides whose packets never meet (here, live's only
    /// packet has no replay packet at its receive time) is named as having
    /// none compared, besides its live-only packet.
    #[test]
    fn a_market_with_nothing_compared_is_named() {
        let (mut live, replay, archive) = sol();
        live.packets.retain(|received, _| *received == R1);
        let replay = replay[1..].to_vec();
        let totals = totals(vec![(SOL, live)], vec![(SOL, archive)], vec![(SOL, replay)]);
        assert_eq!(
            (
                totals.compared,
                totals.markets_none_compared,
                totals.live_only
            ),
            (0, 1, 1),
            "{totals:?}"
        );
    }

    /// An empty book the recorder made (slot 0, null slotIndex) or a venue
    /// image recorded empty is an archived row, published live: missing from
    /// live, it fails, and is not taken for an outage's unseed.
    #[test]
    fn a_recorded_empty_book_missing_live_fails() {
        for recorder_made in [true, false] {
            let (mut live, mut replay, mut archive) = sol();
            live.packets.remove(&R2);
            let venue = if recorder_made { None } else { Some(121 * S) };
            let mut update = empty(R2);
            update.header.venue_timestamp_ns = venue;
            replay[1] = MarketDataPacket::new(vec![update]);
            archive.rows[1] = ArchivedRow {
                empty_book: true,
                recorder_made,
                ..row(R2, 1)
            };
            let check = check(&live, replay, &archive);
            assert_eq!(check.replay_only, 1, "{check:?}");
            assert_eq!(check.outage_unseeds, 0, "{check:?}");
            assert_eq!(
                (check.recorder_empty_books, check.venue_empty_books),
                if recorder_made { (1, 0) } else { (0, 1) }
            );
            assert!(failures(&check) > 0);
        }
    }

    /// The same empty books, published and archived, compare and pass, and
    /// are counted by kind.
    #[test]
    fn recorded_empty_books_compare() {
        let (mut live, mut replay, mut archive) = sol();
        live.packets.get_mut(&R2).unwrap().2 = MarketDataPacket::new(vec![empty(R2)]);
        live.packets.get_mut(&R2).unwrap().1 = Some(R2);
        replay[1] = MarketDataPacket::new(vec![empty(R2)]);
        archive.rows[1] = ArchivedRow {
            empty_book: true,
            recorder_made: true,
            ..row(R2, 1)
        };
        let check = check(&live, replay, &archive);
        assert_eq!(
            (
                check.compared,
                check.recorder_empty_books,
                check.live_empty_books
            ),
            (3, 1, 1),
            "{check:?}"
        );
        assert_eq!(failures(&check), 0, "{check:?}");
    }

    /// Replay's empty book at a hole between segments (no archived row, at
    /// the earlier segment's stop) is excused. The same empty book with no
    /// hole there, or not at the stop, fails.
    #[test]
    fn an_outage_unseed_is_excused_only_at_a_hole() {
        let hole = 121 * S;
        let run = |segments: Vec<(i64, Option<i64>)>, at: u64| {
            let (mut live, mut replay, mut archive) = sol();
            live.packets.remove(&R2);
            archive.rows.remove(1);
            archive.segments = segments;
            replay[1] = MarketDataPacket::new(vec![empty(at)]);
            check(&live, replay, &archive)
        };
        let split = |stop: u64| vec![(90 * S as i64, Some(stop as i64)), (122 * S as i64, None)];
        let check = run(split(hole), hole);
        assert_eq!((check.outage_unseeds, check.compared), (1, 2), "{check:?}");
        assert_eq!(failures(&check), 0, "{check:?}");
        // No hole: the segments touch.
        let check = run(split(122 * S), hole);
        assert_eq!(
            (check.outage_unseeds, check.unexplained),
            (0, 1),
            "{check:?}"
        );
        assert!(failures(&check) > 0);
        // A hole, but elsewhere.
        let check = run(split(hole), hole + 1);
        assert_eq!(check.unexplained, 1, "{check:?}");
        // An unfinalized segment ends where the next one starts.
        let check = run(vec![(90 * S as i64, None), (hole as i64, None)], hole);
        assert_eq!(
            (check.outage_unseeds, failures(&check)),
            (1, 0),
            "{check:?}"
        );
    }

    /// A live empty book matches only an archived one: replay's unseed at a
    /// hole is not one, so a live empty book there is live only.
    #[test]
    fn a_live_empty_book_needs_an_archived_row() {
        let hole = 121 * S;
        let (mut live, mut replay, mut archive) = sol();
        live.packets.get_mut(&R2).unwrap().2 = MarketDataPacket::new(vec![empty(hole)]);
        let (sequence, _, packet) = live.packets.remove(&R2).unwrap();
        live.packets.insert(hole, (sequence, Some(hole), packet));
        archive.rows.remove(1);
        archive.segments = vec![(90 * S as i64, Some(hole as i64)), (122 * S as i64, None)];
        replay[1] = MarketDataPacket::new(vec![empty(hole)]);
        let check = check(&live, replay, &archive);
        assert_eq!(
            (
                check.live_only,
                check.outage_unseeds,
                check.live_empty_books
            ),
            (1, 1, 1),
            "{check:?}"
        );
        assert!(failures(&check) > 0);
    }

    /// After a crash the killed segment is named for its last readable row,
    /// so replay's unseed has that row's receive time and is in its packet,
    /// last. The packet is compared without it, and the unseed is counted.
    #[test]
    fn an_unseed_in_a_rows_packet_is_not_a_mismatch() {
        let (live, mut replay, mut archive) = sol();
        archive.segments = vec![(90 * S as i64, Some(R2 as i64)), (122 * S as i64, None)];
        replay[1] = MarketDataPacket::new(vec![at_venue(book(R2, 2.0), 121 * S), empty(R2)]);
        let check = check(&live, replay, &archive);
        assert_eq!(
            (check.compared, check.mismatches, check.venue_time_problems),
            (3, 0, 0),
            "{check:?}"
        );
        assert_eq!((check.outage_unseeds, check.merged_unseeds), (1, 1));
        assert_eq!(failures(&check), 0, "{check:?}");
    }

    #[test]
    fn holes_are_read_from_the_file_names_as_replay_reads_them() {
        let stops = unseed_stops(&[
            (0, Some(10)),
            (10, Some(20)),
            (25, Some(30)),
            (40, None),
            (50, Some(60)),
        ]);
        // 10 touches the next start; 20 and 30 end recordings; the
        // unfinalized segment at 40 ends at 50; the newest ends nothing.
        assert_eq!(stops, BTreeSet::from([20, 30, 50]));
        assert!(unseed_stops(&[(0, Some(10))]).is_empty());
    }
}
