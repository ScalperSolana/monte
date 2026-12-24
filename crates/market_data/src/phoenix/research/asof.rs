//! The timeline behind [`super::funding::FundingReader`]: one market's
//! rows read again by the documented rule on every prefix, a prefix for
//! each distinct receive time, and each hour's answer kept where it
//! changes.
//!
//! What is known at receive time `t` is the reading of the rows received
//! by `t`, and nothing else: an answer at `t` comes from the prefix ending
//! at the last row received at or before `t`. Rows received at one time
//! (an anchor and the seed it writes) enter together.

use crate::phoenix::funding::hours::{HourRow, Read, RowKind, read_hours};
use crate::phoenix::funding::reading::{
    Reading, UnknownReason, hour_of, hour_reading, outside_rows,
};
use std::collections::{BTreeMap, BTreeSet};

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// What the rows of one prefix say about one hour that some interval falls
/// in. Two prefixes give the same answer when every field is equal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct HourAnswer {
    pub reading: Reading,
    /// The interval starts in the hour, in order.
    pub starts: Vec<i64>,
    /// The rows of the hour's steps, in order.
    pub step_rows: Vec<usize>,
    /// The interval start that names each step, beside `step_rows`.
    pub step_starts: Vec<i64>,
    /// `fundingIntervalSeconds` of the anchors naming it: the first one
    /// other than 3,600 if there is one, else the first anchor's.
    pub interval_seconds: Option<i32>,
    /// For a confirmed zero, the receive time of the row that proves it
    /// (the latest, if the hour has two interval starts).
    pub zero_proof_ns: Option<i64>,
}

/// An hour's answer at one prefix: what the intervals in it say, or, with
/// none, unknown for a reason the prefix's span decides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum State {
    Listed(HourAnswer),
    Unlisted(UnknownReason),
}

/// An hour's answer at a prefix, with since when it has held and how many
/// answers came before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Held {
    pub state: State,
    /// The receive time from which the answer has held: the time of the
    /// prefix it first held at. `None` before any row.
    pub since_ns: Option<i64>,
    pub revision: u32,
}

#[derive(Debug, Default)]
pub(super) struct Timeline {
    /// The distinct receive times, in order.
    pub times: Vec<i64>,
    /// For each time, how many rows were received by it.
    pub ends: Vec<usize>,
    /// For each hour any prefix lists an interval in, the prefixes (by
    /// index into `times`) at which its interval answer changed: `None`
    /// once no interval falls in it any more.
    pub hours: BTreeMap<i64, Vec<(usize, Option<HourAnswer>)>>,
    /// The final prefix's reading, for coverage.
    pub last_read: Read,
}

impl Timeline {
    /// Read `rows` (in receive order) on every prefix.
    pub fn build(rows: &[HourRow]) -> Self {
        let mut timeline = Self::default();
        for (at, row) in rows.iter().enumerate() {
            if timeline.times.last() == Some(&row.received_ns) {
                *timeline.ends.last_mut().expect("a time has an end") = at + 1;
            } else {
                timeline.times.push(row.received_ns);
                timeline.ends.push(at + 1);
            }
        }
        let mut current: BTreeMap<i64, HourAnswer> = BTreeMap::new();
        for (k, end) in timeline.ends.iter().enumerate() {
            let prefix = &rows[..*end];
            let read = read_hours(prefix);
            let answers = answers(&read, prefix);
            let gone: Vec<i64> = current
                .keys()
                .filter(|hour| !answers.contains_key(hour))
                .copied()
                .collect();
            for hour in gone {
                current.remove(&hour);
                timeline.hours.entry(hour).or_default().push((k, None));
            }
            for (hour, answer) in answers {
                if current.get(&hour) != Some(&answer) {
                    timeline
                        .hours
                        .entry(hour)
                        .or_default()
                        .push((k, Some(answer.clone())));
                    current.insert(hour, answer);
                }
            }
            if k + 1 == timeline.ends.len() {
                timeline.last_read = read;
            }
        }
        timeline
    }

    /// The index of the last prefix received by `t_ns`, if any row was.
    pub fn prefix_at(&self, t_ns: i64) -> Option<usize> {
        self.times
            .partition_point(|time| *time <= t_ns)
            .checked_sub(1)
    }

    /// The last prefix's index, if there is a row.
    pub fn last_prefix(&self) -> Option<usize> {
        self.times.len().checked_sub(1)
    }

    /// The interval answer for `hour` at prefix `k`.
    fn listed(&self, hour: i64, k: usize) -> Option<&HourAnswer> {
        let changes = self.hours.get(&hour)?;
        let at = changes.partition_point(|(change, _)| *change <= k);
        changes.get(at.checked_sub(1)?)?.1.as_ref()
    }

    /// The hour's answer at prefix `k`.
    fn state(&self, hour: i64, k: usize) -> State {
        match self.listed(hour, k) {
            Some(answer) => State::Listed(answer.clone()),
            None if outside_rows(hour, self.times[0], self.times[k]) => {
                State::Unlisted(UnknownReason::NotRecorded)
            }
            None => State::Unlisted(UnknownReason::NotNamed),
        }
    }

    /// The hour's answer at prefix `k` (`None`: before any row), since when
    /// it has held and how many answers it had before.
    pub fn held(&self, hour: i64, k: Option<usize>) -> Held {
        let Some(k) = k else {
            return Held {
                state: State::Unlisted(UnknownReason::NotRecorded),
                since_ns: None,
                revision: 0,
            };
        };
        // The answer can change only where the interval answer changes, or
        // where the prefix's span first reaches the hour.
        let mut points: BTreeSet<usize> = BTreeSet::from([0]);
        if let Some(changes) = self.hours.get(&hour) {
            points.extend(
                changes
                    .iter()
                    .map(|(change, _)| *change)
                    .filter(|change| *change <= k),
            );
        }
        let reached = self.times.partition_point(|time| *time < hour * NS);
        if reached <= k {
            points.insert(reached);
        }
        let mut held: Option<(State, usize)> = None;
        let mut revision = 0;
        for point in points {
            let state = self.state(hour, point);
            match &held {
                Some((before, _)) if *before == state => {}
                Some(_) => {
                    revision += 1;
                    held = Some((state, point));
                }
                None => held = Some((state, point)),
            }
        }
        let (state, since) = held.expect("prefix 0 is always a point");
        Held {
            state,
            since_ns: Some(self.times[since]),
            revision,
        }
    }

    /// The hours prefix `k` lists: every hour an interval falls in, and
    /// every hour on the grid inside the span its rows cover.
    pub fn listed_hours(&self, k: Option<usize>) -> BTreeSet<i64> {
        let Some(k) = k else {
            return BTreeSet::new();
        };
        let mut hours: BTreeSet<i64> = self
            .hours
            .keys()
            .filter(|hour| self.listed(**hour, k).is_some())
            .copied()
            .collect();
        let (first_ns, last_ns) = (self.times[0], self.times[k]);
        let mut hour = hour_of(first_ns.div_euclid(NS));
        while hour * NS <= last_ns {
            if !outside_rows(hour, first_ns, last_ns) {
                hours.insert(hour);
            }
            hour += HOUR;
        }
        hours
    }

    /// The prefixes at which the hour's answer changed, oldest first.
    pub fn changes(&self, hour: i64) -> Vec<usize> {
        let Some(k) = self.last_prefix() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut before: Option<State> = None;
        let mut points: BTreeSet<usize> = BTreeSet::from([0]);
        if let Some(changes) = self.hours.get(&hour) {
            points.extend(changes.iter().map(|(change, _)| *change));
        }
        let reached = self.times.partition_point(|time| *time < hour * NS);
        if reached <= k {
            points.insert(reached);
        }
        for point in points {
            let state = self.state(hour, point);
            if before.as_ref() != Some(&state) {
                out.push(point);
                before = Some(state);
            }
        }
        out
    }
}

/// Every hour some interval of `read` falls in, with its answer.
fn answers(read: &Read, rows: &[HourRow]) -> BTreeMap<i64, HourAnswer> {
    let mut groups: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for start in read.intervals.keys() {
        groups.entry(hour_of(*start)).or_default().push(*start);
    }
    // Each interval start's anchors' `fundingIntervalSeconds`, in row order.
    let mut seconds: BTreeMap<i64, Vec<Option<i32>>> = BTreeMap::new();
    for row in rows {
        if let (RowKind::IntervalAnchor, Some(start)) = (row.kind, row.funding_start_interval) {
            if groups.contains_key(&hour_of(start)) {
                seconds
                    .entry(start)
                    .or_default()
                    .push(row.funding_interval_seconds);
            }
        }
    }
    groups
        .into_iter()
        .map(|(hour, starts)| {
            let (reading, step_rows) = hour_reading(read, &starts);
            let step_starts = step_rows
                .iter()
                .map(|row| {
                    starts
                        .iter()
                        .copied()
                        .find(|start| {
                            read.observed_rows
                                .get(start)
                                .is_some_and(|rows| rows.contains(row))
                        })
                        .expect("an observed step's row is kept under its interval start")
                })
                .collect();
            let given: Vec<Option<i32>> = starts
                .iter()
                .flat_map(|start| seconds.get(start).into_iter().flatten().copied())
                .collect();
            let interval_seconds = given
                .iter()
                .copied()
                .find(|seconds| *seconds != Some(3_600))
                .or_else(|| given.first().copied())
                .flatten();
            let zero_proof_ns = match reading {
                Reading::ConfirmedZero => starts
                    .iter()
                    .filter_map(|start| read.zero_proofs.get(start).copied())
                    .max(),
                _ => None,
            };
            (
                hour,
                HourAnswer {
                    reading,
                    starts,
                    step_rows,
                    step_starts,
                    interval_seconds,
                    zero_proof_ns,
                },
            )
        })
        .collect()
}
