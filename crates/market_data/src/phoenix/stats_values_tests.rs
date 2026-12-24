use super::funding::{FundingRow, FundingTracker, RowKind, StatsEntry, parse_stats};
use super::mark::{MarkRow, MarkTracker};
use super::stats_values::{Field, Value};
use super::tests::units;
/// A frame of one SOL entry at `slot`, with `fields` (JSON members, each
/// with its leading comma) after the counter, symbol and timestamp.
fn sol_frame(slot: u64, counter: i64, fields: &str) -> String {
    format!(
        r#"{{"channel":"marketStatsV2","symbols":["SOL"],"slot":{slot},"slotIndex":0,"stats":[{{"cumulativeFundingQuoteLotsPerBaseLot":"{counter}","symbol":"SOL","timestamp":1797584400{fields}}}]}}"#
    )
}

/// The one entry of `frame` through a new mark tracker: its row (or the
/// error that skips it), and the tracker.
fn mark_of(frame: &str) -> (anyhow::Result<Option<MarkRow>>, MarkTracker) {
    let stats = parse_stats(frame).unwrap();
    let wire = stats.entries().next().unwrap().unwrap();
    let mut tracker = MarkTracker::default();
    let row = tracker.observe(&wire, stats.slot, stats.slot_index, 1, 0, units("SOL"));
    (row, tracker)
}

/// SOL's funding rows from `frames`, a second apart in one segment.
fn funding_of(frames: &[String]) -> Vec<FundingRow> {
    let mut tracker = FundingTracker::new("SOL", units("SOL"));
    let mut out = Vec::new();
    for (at, frame) in frames.iter().enumerate() {
        let stats = parse_stats(frame).unwrap();
        let wire = stats.entries().next().unwrap().unwrap();
        let entry = StatsEntry::read(&wire, stats.slot, stats.slot_index).unwrap();
        let received_ns = 1_797_584_400_000_000_000 + i64::try_from(at).unwrap() * 1_000_000_000;
        out.extend(
            tracker
                .on_stats(&entry, received_ns, 1_797_583_500_000_000_000)
                .unwrap(),
        );
    }
    out
}

/// The step row of two frames, the counter going from 100 to 107, both
/// with `fields`.
fn step_of(fields: &str) -> FundingRow {
    let rows = funding_of(&[sol_frame(10, 100, fields), sol_frame(11, 107, fields)]);
    let steps: Vec<FundingRow> = rows
        .into_iter()
        .filter(|row| row.kind == RowKind::CumulativeStep)
        .collect();
    assert_eq!(steps.len(), 1, "{fields}");
    steps.into_iter().next().unwrap()
}

/// How a value is read, for prices and for the open interest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Is {
    Kept,
    Malformed,
}

/// One row per kind of value Phoenix could send.
const VALUES: [(&str, Is, Is); 19] = [
    (r#""""#, Is::Malformed, Is::Malformed),
    (r#""58.12""#, Is::Malformed, Is::Malformed),
    (r#""abc""#, Is::Malformed, Is::Malformed),
    ("true", Is::Malformed, Is::Malformed),
    (r#"{"a":1}"#, Is::Malformed, Is::Malformed),
    ("[58.12]", Is::Malformed, Is::Malformed),
    ("-58.12", Is::Malformed, Is::Malformed),
    ("0", Is::Malformed, Is::Kept),
    ("0.0", Is::Malformed, Is::Kept),
    ("-0", Is::Malformed, Is::Malformed),
    (r#""NaN""#, Is::Malformed, Is::Malformed),
    (r#""Infinity""#, Is::Malformed, Is::Malformed),
    ("5.812e1", Is::Kept, Is::Kept),
    ("1e-7", Is::Kept, Is::Kept),
    ("1e400", Is::Kept, Is::Kept),
    ("58.125", Is::Kept, Is::Kept),
    ("58.105000000000004", Is::Kept, Is::Kept),
    // 40 digits fit the size limit, but not the exact reader.
    (
        "1234567890123456789012345678901234567890",
        Is::Malformed,
        Is::Malformed,
    ),
    // 44 characters: over the size limit, though the reader could take it.
    (
        "0.000000000000000000000000000000000000000058",
        Is::Malformed,
        Is::Malformed,
    ),
];

/// Every kind of value, as `markPrice`, `oraclePrice`, `midPrice` and
/// `openInterest`: a malformed mark writes no mark row and never reaches a
/// funding row; a malformed oracle, mid or open interest is null on the row,
/// which is still written. A well-formed value is kept as its exact text;
/// a well-formed mark off the tick, or past what ticks hold, is written
/// without ticks and counted, and is no settlement mark.
#[test]
fn malformed_values_table() {
    let mark_fields =
        |mark: &str| format!(r#","markPrice":{mark},"markPriceSlot":9,"oraclePrice":55.38"#);
    for (text, price, open_interest) in VALUES {
        // The mark.
        let frame = sol_frame(10, 100, &mark_fields(text));
        let stats = parse_stats(&frame).unwrap();
        let wire = stats.entries().next().unwrap().unwrap();
        let (row, tracker) = mark_of(&frame);
        let step = step_of(&mark_fields(text));
        match price {
            Is::Kept => {
                assert_eq!(wire.value(Field::MarkPrice), Value::WellFormed(text));
                let row = row.unwrap().unwrap();
                assert_eq!(row.mark_price, text);
                let ticks = super::funding::price_ticks(text, units("SOL"));
                assert_eq!(row.mark_price_ticks, ticks, "{text}");
                assert_eq!(tracker.off_grid, u64::from(ticks.is_none()), "{text}");
                assert_eq!(step.mark_price_after.as_deref(), Some(text));
                assert_eq!(
                    step.settlement_mark_price.as_deref(),
                    ticks.map(|_| text),
                    "{text}"
                );
            }
            Is::Malformed => {
                assert!(
                    matches!(wire.value(Field::MarkPrice), Value::Malformed { .. }),
                    "{text}"
                );
                let error = row.unwrap_err().to_string();
                assert!(error.contains("markPrice"), "{text}: {error}");
                assert_eq!((tracker.unmarked, tracker.off_grid), (0, 0), "{text}");
                assert_eq!(step.mark_price_after, None, "{text}");
                assert_eq!(step.settlement_mark_price, None, "{text}");
                assert_eq!(step.settlement_mark_price_ticks, None, "{text}");
            }
        }
        // The other three, beside a well-formed mark.
        for (field, name, rule) in [
            (Field::OraclePrice, "oraclePrice", price),
            (Field::MidPrice, "midPrice", price),
            (Field::OpenInterest, "openInterest", open_interest),
        ] {
            let fields = format!(r#","markPrice":55.39,"markPriceSlot":9,"{name}":{text}"#);
            let frame = sol_frame(10, 100, &fields);
            let stats = parse_stats(&frame).unwrap();
            let wire = stats.entries().next().unwrap().unwrap();
            let row = mark_of(&frame).0.unwrap().unwrap();
            let value = match field {
                Field::OraclePrice => row.oracle_price.clone(),
                Field::MidPrice => row.mid_price.clone(),
                _ => row.open_interest.clone(),
            };
            let kept = (rule == Is::Kept).then(|| text.to_owned());
            assert_eq!(value, kept, "{name} {text}");
            assert_eq!(row.mark_price, "55.39", "{name} {text}");
            match rule {
                Is::Kept => assert_eq!(wire.value(field), Value::WellFormed(text)),
                Is::Malformed => assert!(
                    matches!(wire.value(field), Value::Malformed { .. }),
                    "{name} {text}"
                ),
            }
            if field == Field::OraclePrice {
                assert_eq!(step_of(&fields).oracle_price, kept, "{text}");
            }
        }
    }
    // Absent and `null` are no value: no mark row (counted as without a
    // mark, not as malformed), and a null field that is not counted.
    for fields in [
        r#","markPriceSlot":9"#,
        r#","markPrice":null,"markPriceSlot":9"#,
    ] {
        let frame = sol_frame(10, 100, fields);
        let (row, tracker) = mark_of(&frame);
        assert_eq!(row.unwrap(), None);
        assert_eq!(tracker.unmarked, 1);
        let stats = parse_stats(&frame).unwrap();
        let wire = stats.entries().next().unwrap().unwrap();
        for field in Field::ALL {
            assert_eq!(wire.value(field), Value::Absent, "{fields}");
        }
        assert_eq!(step_of(fields).mark_price_after, None);
    }
    let row = mark_of(&sol_frame(
        10,
        100,
        r#","markPrice":55.39,"oraclePrice":null,"midPrice":null,"openInterest":null"#,
    ))
    .0
    .unwrap()
    .unwrap();
    assert_eq!(
        (row.oracle_price, row.mid_price, row.open_interest),
        (None, None, None)
    );
}
/// Well-formed values keep the exact text sent: float noise, exponents and
/// a zero open interest.
#[test]
fn well_formed_values_keep_their_exact_text() {
    let fields = r#","markPrice":5.812e1,"markPriceSlot":9,"oraclePrice":1e-7,"midPrice":58.105000000000004,"openInterest":0"#;
    let row = mark_of(&sol_frame(10, 100, fields)).0.unwrap().unwrap();
    assert_eq!(
        (
            row.mark_price.as_str(),
            row.mark_price_ticks,
            row.oracle_price.as_deref(),
            row.mid_price.as_deref(),
            row.open_interest.as_deref()
        ),
        (
            "5.812e1",
            Some(5_812),
            Some("1e-7"),
            Some("58.105000000000004"),
            Some("0")
        )
    );
    let step = step_of(fields);
    assert_eq!(step.mark_price_after.as_deref(), Some("5.812e1"));
    assert_eq!(step.settlement_mark_price.as_deref(), Some("5.812e1"));
    assert_eq!(step.settlement_mark_price_ticks, Some(5_812));
    assert_eq!(step.oracle_price.as_deref(), Some("1e-7"));
}

/// A quoted mark and oracle never reach a funding row: the step's
/// `markPriceAfter` and `oraclePrice` are null, and a quoted mark before
/// the step is no settlement mark. The counter's step is still written.
#[test]
fn a_malformed_mark_never_reaches_a_funding_row() {
    let good = r#","markPrice":55.39,"markPriceSlot":9,"oraclePrice":55.38"#;
    let quoted = r#","markPrice":"55.4","markPriceSlot":10,"oraclePrice":"55.39""#;
    let steps = |before: &str, after: &str| -> FundingRow {
        funding_of(&[sol_frame(10, 100, before), sol_frame(11, 107, after)])
            .into_iter()
            .find(|row| row.kind == RowKind::CumulativeStep)
            .unwrap()
    };
    let step = steps(quoted, quoted);
    assert_eq!(step.step, Some(7));
    assert_eq!((step.mark_price_after, step.oracle_price), (None, None));
    assert_eq!(
        (
            step.settlement_mark_price,
            step.settlement_mark_price_ticks,
            step.settlement_mark_price_slot
        ),
        (None, None, None)
    );
    // A well-formed frame before a malformed step frame still gives the
    // settlement mark and oracle; only the step frame's mark is null.
    let step = steps(good, quoted);
    assert_eq!(step.mark_price_after, None);
    assert_eq!(step.oracle_price.as_deref(), Some("55.38"));
    assert_eq!(step.settlement_mark_price.as_deref(), Some("55.39"));
    assert_eq!(step.settlement_mark_price_slot, Some(9));
}

/// A `markPriceSlot` or `timestamp` that cannot be read fails only its own
/// entry: the slot skips the mark row and leaves funding with no
/// settlement mark slot; the timestamp skips both. Neither touches the
/// other markets of the frame.
#[test]
fn a_bad_slot_or_timestamp_fails_only_its_own_entry() {
    let frame = format!(
        r#"{{"channel":"marketStatsV2","slot":10,"slotIndex":0,"stats":[{{"cumulativeFundingQuoteLotsPerBaseLot":"100","symbol":"SOL","timestamp":1797584400,"markPrice":55.39,"markPriceSlot":1.5}},{{"cumulativeFundingQuoteLotsPerBaseLot":"7","symbol":"BTC","timestamp":"x","markPrice":44698.0,"markPriceSlot":9}},{{"cumulativeFundingQuoteLotsPerBaseLot":"5","symbol":"ETH","timestamp":1797584400,"markPrice":1433.2,"markPriceSlot":{}}}]}}"#,
        u64::MAX
    );
    let stats = parse_stats(&frame).unwrap();
    let entries: Vec<_> = stats.entries().map(Result::unwrap).collect();
    assert_eq!(entries.len(), 3);
    let read = |at: usize| StatsEntry::read(&entries[at], stats.slot, stats.slot_index);
    let observe = |at: usize| {
        MarkTracker::default().observe(
            &entries[at],
            stats.slot,
            stats.slot_index,
            1,
            0,
            units("SOL"),
        )
    };
    let sol = read(0).unwrap();
    assert_eq!((sol.counter, sol.mark_price_slot), (100, None));
    assert_eq!(sol.mark_price.as_deref(), Some("55.39"));
    assert!(observe(0).is_err());
    assert!(read(1).is_err());
    assert!(observe(1).is_err());
    // Past an `i64`, as above an `i64` but within a `u64` was before.
    let eth = read(2).unwrap();
    assert_eq!((eth.counter, eth.mark_price_slot), (5, None));
    assert!(observe(2).is_err());
    // Every other kind of slot that cannot be read; a decimal string of an
    // unsigned integer is read, as for the frame's own slot.
    let with_slot = |slot: &str| {
        sol_frame(
            10,
            100,
            &format!(r#","markPrice":55.39,"markPriceSlot":{slot}"#),
        )
    };
    for bad in [
        "-1",
        r#""""#,
        r#""x""#,
        r#""+9""#,
        "18446744073709551616",
        "true",
        "[9]",
    ] {
        let frame = with_slot(bad);
        let stats = parse_stats(&frame).unwrap();
        let wire = stats.entries().next().unwrap().unwrap();
        assert!(wire.mark_price_slot().is_err(), "{bad}");
        let entry = StatsEntry::read(&wire, stats.slot, stats.slot_index).unwrap();
        assert_eq!(entry.mark_price_slot, None, "{bad}");
        assert!(mark_of(&frame).0.is_err(), "{bad}");
    }
    for (good, slot) in [("9", Some(9)), (r#""9""#, Some(9)), ("null", None)] {
        let row = mark_of(&with_slot(good)).0.unwrap().unwrap();
        assert_eq!(row.mark_price_slot, slot, "{good}");
    }
    for timestamp in [r#""timestamp":null,"#, ""] {
        let frame = format!(
            r#"{{"channel":"marketStatsV2","stats":[{{"cumulativeFundingQuoteLotsPerBaseLot":"100","symbol":"SOL",{timestamp}"markPrice":55.39}}]}}"#
        );
        let stats = parse_stats(&frame).unwrap();
        let wire = stats.entries().next().unwrap().unwrap();
        assert!(StatsEntry::read(&wire, None, None).is_err(), "{frame}");
    }
}
