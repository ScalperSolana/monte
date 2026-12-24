//! Funding cash flows of a signed position, from the hours a reader knows.
//!
//! Each step an hour took is one payment, applied once to the position
//! eligible for it: `cash = −eligible base lots × step` quote lots, exact,
//! so a long pays when the step is positive and a short is paid. Public
//! data cannot show what an account settled at, so the eligible position
//! is a declared model ([`EligibleRule`]), never a claim about an account.
//! An hour whose settlement is unknown, or whose eligible position is, is
//! listed and flagged incomplete with the reason, and never counted as a
//! zero. Phoenix settles in discrete hourly steps of an integer counter:
//! nothing accrues between them, and the open hour is not projected.

use super::funding::{
    FundingHour, FundingReader, Knowledge, Status, UnknownReason, Window, hour_of,
};
use crate::phoenix::QUOTE_LOT_DECIMALS;
use crate::phoenix::funding::hours::{NAMING_LEAD_NS, RowKind};
use std::collections::BTreeSet;

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3_600;

/// A market's signed position over time, as the caller vouches for it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PositionTimeline {
    /// (receive time the change took effect, signed base lots after it),
    /// in time order. Before the first change the position is flat.
    pub changes: Vec<(i64, i64)>,
    /// The span the caller vouches for the position over (receive ns,
    /// both included).
    pub known_from_ns: i64,
    pub known_to_ns: i64,
}

impl PositionTimeline {
    /// The signed base lots at `t_ns`: after every change at or before it.
    pub fn at(&self, t_ns: i64) -> i64 {
        let at = self.changes.partition_point(|(time, _)| *time <= t_ns);
        at.checked_sub(1).map_or(0, |at| self.changes[at].1)
    }

    /// Whether the position is vouched for over `[from_ns, to_ns]`.
    pub fn knows(&self, from_ns: i64, to_ns: i64) -> bool {
        self.known_from_ns <= from_ns && to_ns <= self.known_to_ns
    }

    /// The position over `[from_ns, to_ns]` if it held one value all
    /// through.
    pub fn constant(&self, from_ns: i64, to_ns: i64) -> Option<i64> {
        let lots = self.at(from_ns);
        self.changes
            .iter()
            .filter(|(time, _)| *time > from_ns && *time <= to_ns)
            .all(|(_, after)| *after == lots)
            .then_some(lots)
    }
}

/// Which position a payment applies to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EligibleRule {
    /// The position must hold one value over the settlement window, from
    /// the earlier of the step's own interval start and its receive time
    /// to its receive time; a change inside it makes the payment
    /// incomplete. The default.
    #[default]
    ConstantOverSettlementWindow,
    /// The position at the step's receive time. Every payment it computes
    /// is marked, so a reader can tell.
    AtObservation,
}

/// Why a payment is incomplete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Incomplete {
    /// The hour's settlement is unknown, for this reason.
    Settlement(UnknownReason),
    /// The hour's interval is not hourly.
    Unsupported,
    /// The settlement window lies outside the span the position is vouched
    /// for.
    PositionUnknown,
    /// The position changed inside the settlement window.
    PositionChangedInWindow,
}

impl Incomplete {
    /// The reason's name in CSV files, such as `settlement:inside_gap`.
    pub fn name(&self) -> String {
        match self {
            Self::Settlement(reason) => format!("settlement:{}", reason.name()),
            Self::Unsupported => "unsupported".to_owned(),
            Self::PositionUnknown => "position_unknown".to_owned(),
            Self::PositionChangedInWindow => "position_changed_in_window".to_owned(),
        }
    }
}

/// One payment, or one hour with none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Payment {
    pub instrument: String,
    pub hour_s: i64,
    /// The interval start the step belongs to (in an hour with two starts,
    /// the step's own); the hour's latest start for an hour with no step.
    pub interval_start_s: i64,
    /// The step's index in its hour (0 for an hour with no step).
    pub step_index: usize,
    pub status: Status,
    /// Quote lots per base lot.
    pub step: Option<i64>,
    pub eligible_base_lots: Option<i64>,
    /// `−eligible × step` quote lots, exact.
    pub cash_quote_lots: Option<i128>,
    /// The cash in USDC, exact decimal text such as `-0.000070`.
    pub cash_usdc: Option<String>,
    /// The step's receive time.
    pub settled_ns: Option<i64>,
    /// When the hour's answer became known (see `FundingHour::knowable_ns`).
    pub knowable_ns: Option<i64>,
    pub incomplete: Option<Incomplete>,
    /// Computed by [`EligibleRule::AtObservation`].
    pub at_observation: bool,
}

/// A position's funding over the hours it was vouched for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PnlReport {
    pub payments: Vec<Payment>,
    /// The sum of the payments that are known, quote lots.
    pub known_quote_lots: i128,
    /// Whether every payment is known.
    pub complete: bool,
    /// The hours (Unix seconds) with an incomplete payment.
    pub incomplete_hours: Vec<i64>,
}

impl PnlReport {
    /// The payments of the hours `window` lists (by hour start: `from_s`
    /// included, `to_s` excluded, as a view lists hours), with the sum,
    /// completeness and incomplete hours taken from them alone. The
    /// payments were computed from the whole position timeline, so a
    /// position opened before the window is still eligible inside it.
    pub fn within(self, window: Window) -> Self {
        report(
            self.payments
                .into_iter()
                .filter(|payment| window.contains(payment.hour_s))
                .collect(),
        )
    }
}

/// Quote lots as exact USDC text: `-70` is `-0.000070`.
pub fn usdc_text(quote_lots: i128) -> String {
    let places = i32::from(QUOTE_LOT_DECIMALS).unsigned_abs();
    let scale = 10_u128.pow(places);
    let sign = if quote_lots < 0 { "-" } else { "" };
    let magnitude = quote_lots.unsigned_abs();
    format!(
        "{sign}{}.{:0width$}",
        magnitude / scale,
        magnitude % scale,
        width = places as usize
    )
}

/// The hours on the grid that start inside the span a position is vouched
/// for. Each is charged with every payment it has; an hour starting outside
/// the span whose steps may be received inside it is charged too (see
/// [`funding_pnl`]).
pub fn charged_window(positions: &PositionTimeline) -> Window {
    let hour_ns = HOUR * NS;
    let first = (positions.known_from_ns.div_euclid(hour_ns)
        + i64::from(positions.known_from_ns.rem_euclid(hour_ns) != 0))
        * HOUR;
    let last = positions.known_to_ns.div_euclid(hour_ns) * HOUR;
    Window {
        from_s: Some(first),
        to_s: Some(last + HOUR),
    }
}

/// The receive times at which a step the hour names may be received: from
/// [`NAMING_LEAD_NS`] before the hour (or its earliest interval start, if
/// earlier) to an hour after its latest interval start (excluded).
fn naming_span(hour: &FundingHour) -> (i64, i64) {
    let first = hour
        .interval_starts
        .iter()
        .copied()
        .fold(hour.hour_s, i64::min);
    let last = hour.interval_start_s.max(hour.hour_s);
    (first * NS - NAMING_LEAD_NS, last * NS + HOUR * NS)
}

/// The funding of `positions` in `reader`'s market, by what `knowledge`
/// knows. Every hour that starts inside the span the position is vouched
/// for is listed, known or not, with all its payments. So is an hour
/// starting outside it whose steps may be received inside it (from a
/// minute before the hour to its end): an observed one with each step whose
/// settlement window meets the span, flagged when the window leaves it;
/// any other unless joined socket rows ran with no step over the part of
/// the span its step could be received in, so an unknown one is listed
/// incomplete. A step of such an hour settled wholly outside the span is
/// not the span's.
pub fn funding_pnl(
    reader: &FundingReader,
    knowledge: Knowledge,
    positions: &PositionTimeline,
    rule: EligibleRule,
) -> PnlReport {
    pnl_by_hour(reader, positions, rule, |_| knowledge)
}

/// [`funding_pnl`] with each hour read as known `lag_ns` after it starts
/// on the grid: the payments a backtest deciding then would see. No row
/// received later enters an hour's payments.
pub fn funding_pnl_each_hour(
    reader: &FundingReader,
    lag_ns: i64,
    positions: &PositionTimeline,
    rule: EligibleRule,
) -> PnlReport {
    pnl_by_hour(reader, positions, rule, |hour_s| {
        Knowledge::AsOf(hour_s * NS + lag_ns)
    })
}

fn pnl_by_hour(
    reader: &FundingReader,
    positions: &PositionTimeline,
    rule: EligibleRule,
    knowledge_of: impl Fn(i64) -> Knowledge,
) -> PnlReport {
    let inside = charged_window(positions);
    let (from_ns, to_ns) = (positions.known_from_ns, positions.known_to_ns);
    // An hour's interval starts lie inside it, so a step it names is
    // received from a minute before it to the end of the next hour.
    let first = hour_of(from_ns.div_euclid(NS)) - HOUR;
    let last = hour_of((to_ns + NAMING_LEAD_NS).div_euclid(NS));
    let mut payments = Vec::new();
    let mut hour_s = first;
    while hour_s <= last {
        let knowledge = knowledge_of(hour_s);
        let hour = reader.hour(hour_s, knowledge);
        if inside.contains(hour_s) {
            payments.extend(hour_payments(&hour, positions, rule));
        } else if hour.status == Status::Observed {
            // Each step whose settlement window meets the span.
            payments.extend(
                hour_payments(&hour, positions, rule)
                    .into_iter()
                    .filter(|payment| match settlement_window(payment) {
                        Some((start, end)) => start <= to_ns && from_ns <= end,
                        None => true,
                    }),
            );
        } else if may_settle_inside(reader, knowledge, &hour, from_ns, to_ns) {
            payments.extend(hour_payments(&hour, positions, rule));
        }
        hour_s += HOUR;
    }
    report(payments)
}

/// Whether a step of `hour`, which starts outside the span `[from_ns,
/// to_ns]`, may have been received inside it, as `knowledge` knows: the
/// part of the span where one could be received is not all inside one run
/// of joined socket rows, or a step row was received there. Payments come
/// only from socket rows, so a run with no step over that part shows none
/// was.
fn may_settle_inside(
    reader: &FundingReader,
    knowledge: Knowledge,
    hour: &FundingHour,
    from_ns: i64,
    to_ns: i64,
) -> bool {
    let (named_from, named_to) = naming_span(hour);
    let (first, last) = (named_from.max(from_ns), (named_to - 1).min(to_ns));
    if first > last {
        return false;
    }
    let covered = reader
        .coverage_at(knowledge)
        .runs
        .iter()
        .any(|(run_from, run_to)| *run_from < first && last <= *run_to);
    let stepped = reader.rows_at(knowledge).iter().any(|row| {
        row.kind == RowKind::CumulativeStep && (first..=last).contains(&row.received_ns)
    });
    !covered || stepped
}

/// The settlement window of an observed payment: from the earlier of its
/// step's interval start and its receive time to its receive time.
fn settlement_window(payment: &Payment) -> Option<(i64, i64)> {
    let settled_ns = payment.settled_ns?;
    let start_ns = payment.interval_start_s * NS;
    Some((start_ns.min(settled_ns), settled_ns))
}

/// The report over `payments`, each counted once.
fn report(payments: Vec<Payment>) -> PnlReport {
    let mut seen = BTreeSet::new();
    let mut known_quote_lots = 0_i128;
    let mut incomplete_hours = BTreeSet::new();
    for payment in &payments {
        let key = (
            payment.instrument.clone(),
            payment.interval_start_s,
            payment.step_index,
        );
        assert!(seen.insert(key), "a payment counted twice: {payment:?}");
        match (payment.incomplete.as_ref(), payment.cash_quote_lots) {
            (None, Some(cash)) => known_quote_lots += cash,
            _ => {
                incomplete_hours.insert(payment.hour_s);
            }
        }
    }
    PnlReport {
        complete: incomplete_hours.is_empty(),
        known_quote_lots,
        incomplete_hours: incomplete_hours.into_iter().collect(),
        payments,
    }
}

/// The payments of one hour.
pub fn hour_payments(
    hour: &FundingHour,
    positions: &PositionTimeline,
    rule: EligibleRule,
) -> Vec<Payment> {
    let start_ns = hour.interval_start_s * NS;
    let blank = Payment {
        instrument: hour.instrument.clone(),
        hour_s: hour.hour_s,
        interval_start_s: hour.interval_start_s,
        step_index: 0,
        status: hour.status.clone(),
        step: None,
        eligible_base_lots: None,
        cash_quote_lots: None,
        cash_usdc: None,
        settled_ns: None,
        knowable_ns: hour.knowable_ns,
        incomplete: None,
        at_observation: false,
    };
    let settled = |mut payment: Payment, cash: i128| {
        payment.cash_quote_lots = Some(cash);
        payment.cash_usdc = Some(usdc_text(cash));
        payment
    };
    match &hour.status {
        Status::ConfirmedZero => {
            // Nothing is paid whatever the position.
            let mut payment = blank;
            payment.step = Some(0);
            if positions.knows(start_ns, start_ns) {
                payment.eligible_base_lots = Some(positions.at(start_ns));
            }
            vec![settled(payment, 0)]
        }
        Status::Unknown(_) | Status::Unsupported { .. } => {
            // Known only when the position was flat over every time a
            // step of the hour could have been received (its end included).
            let (from_ns, to_ns) = naming_span(hour);
            let mut payment = blank;
            if positions.knows(from_ns, to_ns) && positions.constant(from_ns, to_ns) == Some(0) {
                payment.eligible_base_lots = Some(0);
                return vec![settled(payment, 0)];
            }
            payment.incomplete = Some(match hour.status {
                Status::Unknown(reason) => Incomplete::Settlement(reason),
                _ => Incomplete::Unsupported,
            });
            vec![payment]
        }
        Status::Observed => hour
            .steps
            .iter()
            .enumerate()
            .map(|(index, step)| {
                let mut payment = blank.clone();
                payment.step_index = index;
                payment.interval_start_s = step.interval_start_s;
                payment.step = Some(step.step);
                payment.settled_ns = Some(step.received_ns);
                // The step's own interval start: in an hour with two, the
                // other's would cut the window short.
                let step_start_ns = step.interval_start_s * NS;
                let window = (step_start_ns.min(step.received_ns), step.received_ns);
                if !positions.knows(window.0, window.1) {
                    payment.incomplete = Some(Incomplete::PositionUnknown);
                    return payment;
                }
                let eligible = match rule {
                    EligibleRule::ConstantOverSettlementWindow => {
                        match positions.constant(window.0, window.1) {
                            Some(lots) => lots,
                            None => {
                                payment.incomplete = Some(Incomplete::PositionChangedInWindow);
                                return payment;
                            }
                        }
                    }
                    EligibleRule::AtObservation => {
                        payment.at_observation = true;
                        positions.at(step.received_ns)
                    }
                };
                payment.eligible_base_lots = Some(eligible);
                settled(payment, -i128::from(eligible) * i128::from(step.step))
            })
            .collect(),
    }
}
