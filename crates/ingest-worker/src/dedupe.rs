//! Exact, bounded memory of accepted ingest ids (ADR 0020).
//!
//! Delivery is at least once, so a few retried records can reach Kafka twice. They carry the same
//! id. Two identical lines have different ids, so both stay. Content is never compared.

use std::collections::{HashSet, VecDeque};

/// Ingest ids already accepted. The oldest is forgotten first.
pub struct SeenIds {
    capacity: usize,
    set: HashSet<u128>,
    order: VecDeque<u128>,
    forgotten: u64,
}

impl SeenIds {
    /// Remembers at most `capacity` ids.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            set: HashSet::new(),
            order: VecDeque::new(),
            forgotten: 0,
        }
    }

    /// Records an accepted id.
    pub fn insert(&mut self, id: u128) {
        if self.set.insert(id) {
            self.order.push_back(id);
            while self.order.len() > self.capacity {
                if let Some(old) = self.order.pop_front() {
                    self.set.remove(&old);
                    self.forgotten += 1;
                }
            }
        }
    }

    /// True if this exact id was accepted.
    #[must_use]
    pub fn contains(&self, id: u128) -> bool {
        self.set.contains(&id)
    }

    /// Ids held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.set.len()
    }

    /// True if no id is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    /// Ids dropped from memory to stay within the limit.
    #[must_use]
    pub fn forgotten(&self) -> u64 {
        self.forgotten
    }

    /// Decides which records of a batch to keep. A record is dropped only if its exact id was
    /// accepted earlier or appears earlier in this batch. A record without an id is always kept.
    #[must_use]
    pub fn select(&self, ids: &[Option<u128>]) -> Vec<bool> {
        let mut in_batch: HashSet<u128> = HashSet::with_capacity(ids.len());
        ids.iter()
            .map(|id| id.is_none_or(|id| !self.contains(id) && in_batch.insert(id)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_id_is_dropped_and_a_new_one_kept() {
        let mut seen = SeenIds::new(10);
        seen.insert(1);
        assert_eq!(seen.select(&[Some(1), Some(2)]), [false, true]);
    }

    #[test]
    fn the_same_id_twice_in_a_batch_keeps_the_first() {
        let seen = SeenIds::new(10);
        assert_eq!(
            seen.select(&[Some(7), Some(8), Some(7)]),
            [true, true, false]
        );
    }

    #[test]
    fn records_without_an_id_are_never_dropped() {
        let seen = SeenIds::new(10);
        assert_eq!(seen.select(&[None, None]), [true, true]);
    }

    #[test]
    fn memory_is_bounded_and_counts_what_it_forgets() {
        let mut seen = SeenIds::new(3);
        for id in 1..=5 {
            seen.insert(id);
        }
        assert_eq!(seen.len(), 3);
        assert_eq!(seen.forgotten(), 2);
        assert!(!seen.contains(1));
        assert!(seen.contains(5));
    }

    #[test]
    fn inserting_twice_keeps_one_entry() {
        let mut seen = SeenIds::new(3);
        seen.insert(9);
        seen.insert(9);
        assert_eq!(seen.len(), 1);
    }
}
