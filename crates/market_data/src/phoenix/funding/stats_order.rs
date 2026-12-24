//! The order of one market's `marketStatsV2` entries. Phoenix stamps each
//! frame with the Solana `slot` it had processed and a `slotIndex`, but its
//! SDK marks both optional (Rise 0.21.2 `MarketStatsV2Update.slot` and
//! `slot_index`: `Option`), so a frame may come with either or neither.
//!
//! The rule follows the one for book images (see `book_order`): Phoenix
//! sends a market's frames in order on one socket, so when the key cannot
//! order a frame, the order it came in is the only evidence left.
//!
//! - With both keys known, a lower `(slot, slotIndex)` steps back and is
//!   skipped, and an equal one is the same entry again (a copy or a
//!   conflict, which the tracker tells apart by the counter).
//! - With both slots known, an older slot steps back, a newer one is taken,
//!   and in the same slot a missing index on either side leaves the order
//!   unknown: the frame is taken in the order it came.
//! - A frame without a slot, or after one without, is taken in the order it
//!   came.
//!
//! The last key is the newest slot and the highest index known in it. A
//! frame without a slot leaves it as it was, so a frame that has one is
//! still compared with the newest known.

use std::fmt;

/// A stats frame's `(slot, slotIndex)`, each `None` when Phoenix sent none.
pub(in crate::phoenix) type StatsKey = (Option<i64>, Option<i32>);

/// Where a frame falls against the last one taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::phoenix) enum Placed {
    /// After it, by slot or by index.
    After,
    /// At its key, both fully known.
    Same,
    /// Its order unknown, a slot or an index missing: taken in the order it
    /// came.
    Unordered,
    /// Behind it: skipped.
    Behind,
}

/// One market's last stats key and what the rule has counted.
#[derive(Debug, Default)]
pub(in crate::phoenix) struct StatsOrder {
    last: Option<StatsKey>,
    /// Frames skipped for stepping back.
    pub(in crate::phoenix) stepped_back: u64,
    /// Frames that came without a `slot`.
    pub(in crate::phoenix) unslotted: u64,
    /// Frames that came without a `slotIndex`.
    pub(in crate::phoenix) unindexed: u64,
    /// Frames taken in the order they came, their key unable to order them.
    pub(in crate::phoenix) unordered: u64,
}

impl StatsOrder {
    /// Place a frame, counting it, and note it as the last one if it is
    /// taken. A frame at the last key (`Same`) leaves the key as it is.
    pub(in crate::phoenix) fn place(&mut self, key: StatsKey) -> Placed {
        let (slot, index) = key;
        self.unslotted += u64::from(slot.is_none());
        self.unindexed += u64::from(index.is_none());
        let placed = self.placement(key);
        match placed {
            Placed::After => self.last = Some(key),
            Placed::Unordered => {
                self.unordered += 1;
                self.last = match (self.last, slot) {
                    // The same slot: keep the highest index known in it.
                    (Some((Some(last_slot), last_index)), Some(_)) => {
                        Some((Some(last_slot), index.or(last_index)))
                    }
                    (_, Some(_)) => Some(key),
                    (last, None) => last,
                };
            }
            Placed::Same => {}
            Placed::Behind => self.stepped_back += 1,
        }
        placed
    }

    /// Where `key` falls against the last key taken, changing nothing.
    pub(in crate::phoenix) fn placement(&self, key: StatsKey) -> Placed {
        let (slot, index) = key;
        match (self.last, slot) {
            (None, _) => Placed::After,
            (Some((Some(last_slot), _)), Some(slot)) if slot > last_slot => Placed::After,
            (Some((Some(last_slot), _)), Some(slot)) if slot < last_slot => Placed::Behind,
            (Some((Some(_), Some(last_index))), Some(_)) => match index {
                Some(index) if index < last_index => Placed::Behind,
                Some(index) if index == last_index => Placed::Same,
                Some(_) => Placed::After,
                None => Placed::Unordered,
            },
            _ => Placed::Unordered,
        }
    }

    /// Whether `key`, fully known, is the last key: the frame just placed
    /// set it, so a later frame at it is compared with that frame.
    pub(in crate::phoenix) fn is_key(&self, key: StatsKey) -> bool {
        key.0.is_some() && key.1.is_some() && self.last == Some(key)
    }
}

/// A stats key as `(slot, slotIndex)`, `?` for a part Phoenix did not send.
pub(in crate::phoenix) struct ShowStatsKey(
    pub(in crate::phoenix) Option<u64>,
    pub(in crate::phoenix) Option<u64>,
);

impl fmt::Display for ShowStatsKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let part =
            |value: Option<u64>| value.map_or_else(|| "?".to_owned(), |value| value.to_string());
        write!(formatter, "({}, {})", part(self.0), part(self.1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place_all(keys: &[StatsKey]) -> (Vec<Placed>, StatsOrder) {
        let mut order = StatsOrder::default();
        let placed = keys.iter().map(|key| order.place(*key)).collect();
        (placed, order)
    }

    use Placed::{After, Behind, Same, Unordered};

    #[test]
    fn known_keys_order_frames_and_zero_is_an_index() {
        let (placed, order) = place_all(&[
            (Some(100), Some(5)),
            (Some(100), Some(5)),
            (Some(100), Some(6)),
            (Some(100), Some(0)),
            (Some(101), Some(0)),
            (Some(100), Some(9)),
        ]);
        assert_eq!(placed, [After, Same, After, Behind, After, Behind]);
        assert_eq!(
            (
                order.stepped_back,
                order.unslotted,
                order.unindexed,
                order.unordered
            ),
            (2, 0, 0, 0)
        );
    }

    /// A missing index is never "the same entry" nor behind in its slot: it
    /// is taken in the order it came. The slot still orders it.
    #[test]
    fn a_missing_index_is_taken_in_the_order_it_came() {
        let (placed, order) = place_all(&[
            (Some(100), Some(3)),
            (Some(100), None),
            (Some(100), None),
            (Some(100), Some(3)),
            (Some(100), Some(2)),
            (Some(99), None),
            (Some(101), None),
            (Some(101), Some(0)),
        ]);
        assert_eq!(
            placed,
            [
                After, Unordered, Unordered, Same, Behind, Behind, After, Unordered
            ]
        );
        assert_eq!(
            (
                order.stepped_back,
                order.unslotted,
                order.unindexed,
                order.unordered
            ),
            (2, 0, 4, 3)
        );
    }

    /// A frame without a slot cannot be ordered: taken, and the newest
    /// known key still orders the frames that have one.
    #[test]
    fn a_missing_slot_is_taken_and_keeps_the_last_known_key() {
        let (placed, order) = place_all(&[
            (None, None),
            (None, None),
            (Some(100), Some(4)),
            (None, Some(1)),
            (Some(100), Some(4)),
            (Some(100), Some(3)),
        ]);
        assert_eq!(
            placed,
            [After, Unordered, Unordered, Unordered, Same, Behind]
        );
        assert_eq!(
            (
                order.stepped_back,
                order.unslotted,
                order.unindexed,
                order.unordered
            ),
            (1, 3, 2, 3)
        );
    }

    #[test]
    fn keys_show_what_phoenix_sent() {
        assert_eq!(ShowStatsKey(Some(100), Some(0)).to_string(), "(100, 0)");
        assert_eq!(ShowStatsKey(None, None).to_string(), "(?, ?)");
    }
}
