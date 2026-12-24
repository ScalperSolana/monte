//! Reading what the ordering measurement takes from an archive: one
//! market's finalized events segments, split into runs at every hole
//! between segments, each row as its key and the top of its image or its
//! trade only. One file is decoded at a time and no book is kept.

use super::archive::{Archive, Fields, Segments, Stream};
use super::ordering::{Event, Row};
use anyhow::{Result, bail};
use apache_avro::types::Value;

/// One `phoenix_market_event.avsc` row as the measurement takes it.
pub fn ordering_row(value: &Value) -> Result<Row> {
    let fields = Fields::of(value)?;
    let payload = Fields::of(Fields::required("payload", fields.get("payload"))?)?;
    let event = match Fields::required("eventType", fields.symbol("eventType")?)? {
        "Snapshot" => {
            let best = |name: &str| -> Result<Option<f64>> {
                let Some(Value::Array(levels)) = payload.get(name) else {
                    bail!("{name} is not an array");
                };
                levels
                    .first()
                    .map(|level| Fields::required("price", Fields::of(level)?.double("price")?))
                    .transpose()
            };
            Event::Image(best("bids")?.zip(best("asks")?))
        }
        "Trade" => Event::Trade {
            id: Fields::required("sourceSequence", fields.long("sourceSequence")?)?,
            buy: match Fields::required("side", payload.symbol("side")?)? {
                "Buy" => true,
                "Sell" => false,
                other => bail!("side {other}"),
            },
            price: Fields::required("price", payload.double("price")?)?,
        },
        other => bail!("eventType {other} is not one the recorder writes"),
    };
    let slot = fields.long("slot")?;
    let index = fields.int("slotIndex")?;
    Ok(Row {
        received_ns: Fields::required("receivedTimestampNs", fields.long("receivedTimestampNs")?)?,
        key: slot.filter(|s| *s > 0).zip(index.map(i64::from)),
        event,
    })
}

/// Where the recorder's runs start among one market's segments, taken in
/// order of their start. A segment starting after every segment before it
/// stopped follows a hole (the recorder was down: a restart, a kill, a
/// venue reset) and starts a new run. One starting at or before that stop
/// continues the run: the next file of a rotation starts exactly where the
/// last stopped, and a segment inside a longer one adds nothing to where
/// the run has reached. Restarts close together with no segment between
/// them leave one hole, so one new run.
#[derive(Clone, Copy, Debug, Default)]
pub struct RunStarts {
    reached_ns: Option<i64>,
}

impl RunStarts {
    /// Whether the segment `[start_ns, stop_ns)`, the next by its start,
    /// starts a new run.
    pub fn starts_run(&mut self, start_ns: i64, stop_ns: i64) -> bool {
        let starts = self.reached_ns.is_none_or(|reached| start_ns > reached);
        self.reached_ns = Some(
            self.reached_ns
                .map_or(stop_ns, |reached| reached.max(stop_ns)),
        );
        starts
    }
}

/// One market's rows received in `[from_ns, to_ns)`, run by run (see
/// [`RunStarts`]). Only finalized segments are read.
pub fn read_runs(
    archive: &Archive,
    market: &str,
    (from_ns, to_ns): (i64, i64),
) -> Result<Vec<Vec<Row>>> {
    let mut runs: Vec<Vec<Row>> = Vec::new();
    let mut starts = RunStarts::default();
    let mut listing = None;
    for segment in archive.segments(Stream::Events, market, Segments::Finalized)? {
        let stop = segment.stop_ns.unwrap_or(i64::MAX);
        if stop < from_ns || segment.start_ns >= to_ns {
            continue;
        }
        let id = segment.live_listing(Stream::Events, &format!("PHOENIX.{market}"))?;
        if listing.get_or_insert_with(|| id.clone()) != &id {
            bail!("cannot align different Phoenix listings for {market}");
        }
        if starts.starts_run(segment.start_ns, stop) {
            runs.push(Vec::new());
        }
        let run = runs.last_mut().expect("a run was opened");
        segment.each_row(ordering_row, |row| {
            if row.received_ns >= from_ns && row.received_ns < to_ns {
                run.push(row);
            }
        })?;
    }
    runs.retain(|run| !run.is_empty());
    Ok(runs)
}
