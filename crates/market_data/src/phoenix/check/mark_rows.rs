//! The mark check's row checks: headers, order, repeats, values and ticks.

use super::archive::MarkRecord;
use super::decimal::Exact;
use super::funding::symbol_of;
use super::mark::{Header, SegmentRows};
use crate::phoenix::stats_values::{self, Field};
use monte_venues::phoenix::MarketDefinition;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// Problems counted by kind, each with where it was first seen.
#[derive(Default)]
pub(super) struct Tally(BTreeMap<String, (usize, String)>);

impl Tally {
    pub(super) fn note(&mut self, kind: impl Into<String>, at: impl FnOnce() -> String) {
        self.0
            .entry(kind.into())
            .and_modify(|(count, _)| *count += 1)
            .or_insert_with(|| (1, at()));
    }

    pub(super) fn lines(self) -> impl Iterator<Item = String> {
        self.0
            .into_iter()
            .map(|(kind, (count, first))| format!("{kind}: {count} (first: {first})"))
    }
}

/// A header's definition, or the problem with it.
pub(super) fn header_definition(
    header: &Header,
    stream: &str,
    market: &str,
    problems: &mut Vec<String>,
) -> Option<(MarketDefinition, Exact)> {
    if header.stream.as_deref() != Some(stream) {
        problems.push(format!(
            "{}: header stream {:?}, not {stream:?}",
            header.path, header.stream
        ));
    }
    if header.symbol.as_deref() != Some(market) {
        problems.push(format!(
            "{}: header symbol {:?}, not {market:?}",
            header.path, header.symbol
        ));
    }
    let Some(text) = &header.definition else {
        problems.push(format!("{}: no market_definition header", header.path));
        return None;
    };
    let definition = match serde_json::from_str::<MarketDefinition>(text) {
        Ok(definition) => definition,
        Err(error) => {
            problems.push(format!(
                "{}: market_definition cannot be read: {error}",
                header.path
            ));
            return None;
        }
    };
    let Some(tick) = Exact::parse(&definition.price_tick).filter(|tick| !tick.is_zero()) else {
        problems.push(format!(
            "{}: price_tick {:?} is not a decimal",
            header.path, definition.price_tick
        ));
        return None;
    };
    Some((definition, tick))
}

/// Whether `text` is a well-formed `field` by the recorder's value rule.
fn well_formed(text: &str, field: Field) -> bool {
    RawValue::from_string(text.to_owned()).is_ok_and(|raw| {
        matches!(
            stats_values::read_value(Some(&raw), field),
            stats_values::Value::WellFormed(_)
        )
    })
}

/// The row checks over one market's mark segments; the price tick of each.
/// Each row must name the market exactly as its segment's definition spells
/// it (`kBONK`, in the folder `KBONKUSDCP`); the folder's symbol stands in
/// only for a segment whose definition cannot be read, itself a problem.
pub(super) fn check_rows(
    market: &str,
    segments: &[SegmentRows<MarkRecord>],
    problems: &mut Vec<String>,
) -> Vec<Option<Exact>> {
    let mut tally = Tally::default();
    let mut ticks = Vec::with_capacity(segments.len());
    let mut last_received: Option<i64> = None;
    let mut last_key: Option<(i64, i32)> = None;
    for segment in segments {
        let path = &segment.header.path;
        let definition = header_definition(&segment.header, "mark", market, problems);
        let symbol = definition.as_ref().map_or_else(
            || symbol_of(market).to_owned(),
            |(definition, _)| definition.venue_symbol.clone(),
        );
        let tick = definition.map(|(_, tick)| tick);
        ticks.push(tick);
        if segment.rows.is_empty() {
            problems.push(format!("{path}: no rows (every segment opens with a row)"));
        }
        let mut previous: Option<&MarkRecord> = None;
        for (at, row) in segment.rows.iter().enumerate() {
            let here = || format!("{path} row {at}");
            if row.symbol != symbol {
                tally.note(
                    format!("rows naming {:?}, not {symbol:?}", row.symbol),
                    here,
                );
            }
            if last_received.is_some_and(|last| row.received_ns < last) {
                tally.note("rows out of receive order", here);
            }
            last_received = Some(row.received_ns);
            if let (Some(slot), Some(index)) = (row.slot, row.slot_index) {
                if last_key.is_some_and(|last| (slot, index) <= last) {
                    tally.note("(slot, slotIndex) not strictly increasing", here);
                }
                last_key = Some((slot, index));
            }
            if previous.is_some_and(|previous| {
                (
                    &previous.mark_price,
                    previous.mark_price_slot,
                    &previous.oracle_price,
                ) == (&row.mark_price, row.mark_price_slot, &row.oracle_price)
            }) {
                tally.note(
                    "rows repeating the last row's mark, mark slot and oracle",
                    here,
                );
            }
            previous = Some(row);
            let values = [
                (Field::MarkPrice, Some(&row.mark_price)),
                (Field::OraclePrice, row.oracle_price.as_ref()),
                (Field::MidPrice, row.mid_price.as_ref()),
                (Field::OpenInterest, row.open_interest.as_ref()),
            ];
            for (field, text) in values {
                if text.is_some_and(|text| !well_formed(text, field)) {
                    tally.note(format!("malformed {}", field.name()), here);
                }
            }
            let (Some(tick), Some(mark)) = (tick, Exact::parse_number(&row.mark_price)) else {
                continue;
            };
            match row.mark_price_ticks {
                Some(count) => {
                    if !mark.within_noise_of_units(tick, i128::from(count)) {
                        tally.note("markPriceTicks × price_tick differs from markPrice", here);
                    }
                }
                None => {
                    if mark
                        .whole_units(tick)
                        .is_some_and(|count| i64::try_from(count).is_ok())
                    {
                        tally.note("no markPriceTicks on a mark on the tick", here);
                    }
                }
            }
        }
    }
    problems.extend(tally.lines());
    ticks
}
