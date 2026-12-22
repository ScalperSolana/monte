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
//! - **Excluded:** messages on other subjects (such as
//!   `md.phoenix.instruments`), envelopes without a packet (heartbeats), and
//!   funding, which is not published.
//! - **Reported, not failed:** replay packets outside the tap's span, and
//!   empty books replay makes itself where a recording stops (an outage),
//!   which the live stream never publishes.
//!
//! It also prints socket read to publish, and tap minus publish, per market.
//! The exit status is non-zero when any packet, venue time, order or
//! sequence check fails, or a packet is on one side only.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use apache_avro::Reader;
use apache_avro::types::Value;
use monte_core::InstrumentId;
use monte_engine::MarketDataPacket;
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

#[derive(Default)]
struct Totals {
    compared: usize,
    mismatches: usize,
    live_only: usize,
    replay_only: usize,
    venue_time_problems: usize,
    order_problems: usize,
    sequence_gaps: usize,
    row_sequence_problems: usize,
}

impl Totals {
    fn failures(&self) -> usize {
        self.mismatches
            + self.live_only
            + self.replay_only
            + self.venue_time_problems
            + self.order_problems
            + self.sequence_gaps
            + self.row_sequence_problems
    }
}

fn compare(tap_path: &Path, root: &Path, (start, end): (u64, u64)) -> Result<usize> {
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

    println!("\n== live against replay, received in the window");
    let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf()))?;
    let events = root.join("phoenix/events");
    let mut markets: Vec<String> = std::fs::read_dir(&events)
        .with_context(|| events.display().to_string())?
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    markets.sort();
    let empty = LiveMarket::default();
    for market_dir in &markets {
        let instrument = InstrumentId::from(format!("PHOENIX.{market_dir}").as_str());
        let market = live.get(instrument.as_str()).unwrap_or(&empty);
        compare_market(
            &reader,
            &events.join(market_dir),
            &instrument,
            market,
            (start, end),
            &mut totals,
        )?;
    }
    println!(
        "\nTOTAL compared={} mismatches={} live_only={} replay_only={} venue_time_problems={} order_problems={} sequence_gaps={} row_sequence_problems={}",
        totals.compared,
        totals.mismatches,
        totals.live_only,
        totals.replay_only,
        totals.venue_time_problems,
        totals.order_problems,
        totals.sequence_gaps,
        totals.row_sequence_problems
    );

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

fn compare_market(
    reader: &HistoricalMarketDataReader,
    market_dir: &Path,
    instrument: &InstrumentId,
    market: &LiveMarket,
    (start, end): (u64, u64),
    totals: &mut Totals,
) -> Result<()> {
    let in_window = |ns: u64| ns >= start && ns < end;
    // Receive time -> (replay packet without venue time, its envelope venue time).
    let mut replay: BTreeMap<u64, (MarketDataPacket, u64)> = BTreeMap::new();
    let mut venue_time_problems = 0;
    let mut outage_unseeds = 0;
    for packet in reader.load_packets(instrument, start.saturating_sub(1), end)? {
        let received = packet.timestamp();
        if !in_window(received) {
            continue;
        }
        let mut updates = packet.into_updates();
        let last = updates.last().map(|update| {
            update
                .header
                .venue_timestamp_ns
                .unwrap_or(update.header.timestamp_ns)
        });
        for update in &mut updates {
            match update.header.venue_timestamp_ns.take() {
                Some(venue) if venue % 1_000_000_000 == 0 => {}
                Some(_) => venue_time_problems += 1,
                // Only an empty book the recorder (or replay) made has none.
                None => {
                    if !update
                        .as_book_snapshot()
                        .is_some_and(|book| book.bids.is_empty() && book.asks.is_empty())
                    {
                        venue_time_problems += 1;
                    }
                }
            }
        }
        let packet = MarketDataPacket::new(updates);
        if !market.packets.contains_key(&received) && is_empty_book(&packet) {
            // Replay unseeds where a recording stops; live never sends it.
            outage_unseeds += 1;
            continue;
        }
        replay.insert(received, (packet, last.unwrap_or(received)));
    }

    let (mut compared, mut mismatches, mut live_only) = (0, 0, 0);
    for (received, ((_, sequence), venue, live_packet)) in &market.packets {
        let Some((replayed, replay_venue)) = replay.get(received) else {
            live_only += 1;
            println!("{instrument}: live only, sequence {sequence}, received {received}");
            continue;
        };
        compared += 1;
        if live_packet != replayed {
            mismatches += 1;
            if mismatches <= 3 {
                println!(
                    "{instrument}: MISMATCH sequence {sequence}, received {received}\n  live   {live_packet:?}\n  replay {replayed:?}"
                );
            }
        }
        if *venue != Some(*replay_venue) {
            venue_time_problems += 1;
            if venue_time_problems <= 3 {
                println!(
                    "{instrument}: venue time sequence {sequence}: envelope {venue:?}, replay {replay_venue}"
                );
            }
        }
    }
    venue_time_problems += market.live_venue_times;
    let replay_only: Vec<u64> = replay
        .keys()
        .filter(|received| !market.packets.contains_key(received))
        .copied()
        .collect();
    // Replay packets the tap could not have seen: before it started or after
    // it stopped.
    let (inside, outside): (Vec<u64>, Vec<u64>) = replay_only.iter().partition(|received| {
        market
            .span
            .is_some_and(|(a, b)| **received >= a && **received <= b)
    });
    for received in inside.iter().take(3) {
        println!("{instrument}: replay only, received {received}");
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
    let order_ok = live_order == replay_order;

    // Each archived row's sequence number is its envelope's.
    let mut row_sequences: BTreeMap<u64, BTreeSet<i64>> = BTreeMap::new();
    let mut rows = 0;
    for (received, sequence) in archived_rows(market_dir)? {
        if in_window(received as u64) {
            rows += 1;
            row_sequences
                .entry(received as u64)
                .or_default()
                .insert(sequence);
        }
    }
    let row_sequence_problems = market
        .packets
        .iter()
        .filter(|(received, ((_, sequence), _, _))| {
            row_sequences.get(received).is_some_and(|sequences| {
                sequences.len() != 1 || !sequences.contains(&(*sequence as i64))
            })
        })
        .count();

    println!(
        "{instrument}: live={} replay={} compared={compared} mismatches={mismatches} live_only={live_only} replay_only={} (outside the tap's span {}) outage_unseeds={outage_unseeds} venue_time_problems={venue_time_problems} duplicate_receive_times={} order_same={order_ok} archived_rows={rows} row_sequence_problems={row_sequence_problems}",
        market.packets.len(),
        replay.len(),
        inside.len(),
        outside.len(),
        market.duplicate_receive_times,
    );
    totals.compared += compared;
    totals.mismatches += mismatches + market.duplicate_receive_times;
    totals.live_only += live_only;
    totals.replay_only += inside.len();
    totals.venue_time_problems += venue_time_problems;
    totals.order_problems += usize::from(!order_ok);
    totals.row_sequence_problems += row_sequence_problems;
    Ok(())
}

fn is_empty_book(packet: &MarketDataPacket) -> bool {
    packet.updates().iter().all(|update| {
        update
            .as_book_snapshot()
            .is_some_and(|book| book.bids.is_empty() && book.asks.is_empty())
    })
}

/// (receive time, sequence number) of every archived row of one market.
fn archived_rows(market_dir: &Path) -> Result<Vec<(i64, i64)>> {
    let mut files = Vec::new();
    collect_avro(market_dir, &mut files)?;
    files.sort();
    let mut rows = Vec::new();
    for file in files {
        let opened = std::fs::File::open(&file).with_context(|| file.display().to_string())?;
        for value in Reader::new(opened)? {
            let value = value?;
            rows.push((
                long(field(&value, "receivedTimestampNs")?)?,
                long(field(&value, "sequenceNumber")?)?,
            ));
        }
    }
    Ok(rows)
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
