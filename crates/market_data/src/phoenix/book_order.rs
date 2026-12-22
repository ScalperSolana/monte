//! The order of one market's book images. Phoenix gives each image the
//! Solana `slot` and, usually, a `slotIndex` within it, but its SDK marks
//! the index optional (Rise 0.21.2 `L2BookMessage.slot_index:
//! Option<u32>`), so an image may come without one.
//!
//! The rule, applied once, as an image is read and before it is archived
//! or published, so replay (which replays the archived rows in the order
//! they came) and the live stream see the same images:
//!
//! - An image of an older slot than the last one taken is dropped.
//! - An image of a newer slot is taken, with or without an index.
//! - In the last image's slot, two known indexes are compared (0 is a
//!   valid index): a lower one is dropped, an equal or higher one taken.
//! - In the last image's slot, when either index is missing, the order is
//!   unknown. The image is taken in the order it came: Phoenix sends a
//!   market's images in order on one socket, so receive order is the only
//!   evidence left, and dropping could lose the slot's newest image.
//!
//! The last key is the newest slot and the highest index known in it: a
//! newer slot takes the new image's index or none, never one carried over
//! from an older slot.

use std::fmt;

/// A book image's `(slot, slotIndex)`, without an index when Phoenix sent
/// none.
pub(super) type BookKey = (u64, Option<u32>);

/// Where an image falls against the last one taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Placed {
    /// After it, by slot or by index.
    After,
    /// In its slot with either index unknown: taken in the order it came.
    Unordered,
    /// Behind it: dropped.
    Behind,
}

/// One market's last book image and what the rule has counted.
#[derive(Debug, Default)]
pub(super) struct BookOrder {
    last: Option<BookKey>,
    /// Images dropped for stepping back.
    pub(super) stale: u64,
    /// Images that came without a `slotIndex`.
    pub(super) unindexed: u64,
    /// Images taken in the order they came, their order in the slot unknown.
    pub(super) unordered: u64,
}

impl BookOrder {
    /// Place an image, counting it, and note it as the last one unless it
    /// is dropped.
    pub(super) fn place(&mut self, key: BookKey) -> Placed {
        let (slot, index) = key;
        if index.is_none() {
            self.unindexed += 1;
        }
        let placed = match self.last {
            None => Placed::After,
            Some((last_slot, _)) if slot > last_slot => Placed::After,
            Some((last_slot, _)) if slot < last_slot => Placed::Behind,
            Some((_, Some(last_index))) => match index {
                Some(index) if index < last_index => Placed::Behind,
                Some(_) => Placed::After,
                None => Placed::Unordered,
            },
            Some((_, None)) => Placed::Unordered,
        };
        match placed {
            Placed::After => self.last = Some(key),
            Placed::Unordered => {
                self.unordered += 1;
                let last_index = self.last.and_then(|(_, index)| index);
                self.last = Some((slot, index.or(last_index)));
            }
            Placed::Behind => self.stale += 1,
        }
        placed
    }

    /// The last image's key.
    pub(super) fn last(&self) -> Option<BookKey> {
        self.last
    }
}

/// A book key as `(slot, slotIndex)`, or `(slot, no index)`.
pub(super) struct ShowKey(pub(super) BookKey);

impl fmt::Display for ShowKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            (slot, Some(index)) => write!(formatter, "({slot}, {index})"),
            (slot, None) => write!(formatter, "({slot}, no index)"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Feed `keys` in order: where each fell, and the counts.
    fn place_all(keys: &[BookKey]) -> (Vec<Placed>, BookOrder) {
        let mut order = BookOrder::default();
        let placed = keys.iter().map(|key| order.place(*key)).collect();
        (placed, order)
    }

    use Placed::{After, Behind, Unordered};

    #[test]
    fn known_indexes_order_a_slot_and_zero_is_one() {
        let (placed, order) = place_all(&[
            (100, Some(5)),
            (100, Some(5)),
            (100, Some(6)),
            (100, Some(0)),
            (101, Some(0)),
            (100, Some(9)),
        ]);
        assert_eq!(placed, [After, After, After, Behind, After, Behind]);
        assert_eq!((order.stale, order.unindexed, order.unordered), (2, 0, 0));
        assert_eq!(order.last(), Some((101, Some(0))));
    }

    /// A missing index after a known one, and a known one after a missing
    /// one, are both taken in the order they came: never dropped as if
    /// "no index" sorted first. The highest index known in the slot still
    /// drops a lower one later.
    #[test]
    fn a_missing_index_in_the_slot_is_taken_in_the_order_it_came() {
        let (placed, order) = place_all(&[
            (100, Some(3)),
            (100, None),
            (100, Some(0)),
            (100, None),
            (100, Some(4)),
            (100, Some(2)),
        ]);
        assert_eq!(placed, [After, Unordered, Behind, Unordered, After, Behind]);
        assert_eq!((order.stale, order.unindexed, order.unordered), (2, 2, 2));
        assert_eq!(order.last(), Some((100, Some(4))));

        let (placed, order) =
            place_all(&[(100, None), (100, Some(0)), (100, None), (100, Some(0))]);
        assert_eq!(placed, [After, Unordered, Unordered, After]);
        assert_eq!(order.last(), Some((100, Some(0))));
    }

    /// The slot still orders unindexed images, and a newer slot never
    /// keeps the older slot's index.
    #[test]
    fn the_slot_orders_unindexed_images() {
        let (placed, order) = place_all(&[
            (100, Some(7)),
            (101, None),
            (100, None),
            (100, Some(9)),
            (101, Some(0)),
            (102, None),
            (102, None),
        ]);
        assert_eq!(
            placed,
            [After, After, Behind, Behind, Unordered, After, Unordered]
        );
        assert_eq!((order.stale, order.unindexed, order.unordered), (2, 4, 2));
        assert_eq!(order.last(), Some((102, None)));
    }

    #[test]
    fn keys_show_their_index_or_none() {
        assert_eq!(ShowKey((100, Some(0))).to_string(), "(100, 0)");
        assert_eq!(ShowKey((100, None)).to_string(), "(100, no index)");
    }
}
