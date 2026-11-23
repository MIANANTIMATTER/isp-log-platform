//! Exact, bounded memory of ingest ids, so a retried line is written to Kafka only once.
//!
//! A line is suppressed only when this exact id is already delivered. A batch that repeats an id
//! still in flight is refused, and rsyslog retries it once the first attempt has an outcome.
//! Content is never compared, and a false match is impossible.

use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// What to do with the lines of a batch.
#[derive(Debug, Default)]
pub struct Claim {
    /// Index of each line this batch must send.
    pub send: Vec<usize>,
    /// Lines already delivered, so not sent again.
    pub suppressed: u64,
}

/// Another batch has one of these ids in flight, so its outcome is not known yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlight;

#[derive(Default)]
struct State {
    delivered: HashSet<u128>,
    order: VecDeque<u128>,
    in_flight: HashSet<u128>,
}

/// Delivered and in-flight ids.
pub struct RecentIds {
    capacity: usize,
    state: Mutex<State>,
}

impl RecentIds {
    /// Remembers at most `capacity` delivered ids. The oldest is forgotten first.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Mutex::new(State::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update leaves the sets consistent, so a poisoned lock still holds valid data.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn remember(&self, state: &mut State, id: u128) {
        if state.delivered.insert(id) {
            state.order.push_back(id);
            while state.order.len() > self.capacity {
                if let Some(old) = state.order.pop_front() {
                    state.delivered.remove(&old);
                }
            }
        }
    }

    /// Records ids already in Kafka, found when the receiver starts.
    pub fn seed(&self, ids: impl IntoIterator<Item = u128>) {
        let mut state = self.lock();
        for id in ids {
            self.remember(&mut state, id);
        }
    }

    /// The number of delivered ids held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().delivered.len()
    }

    /// True if no delivered id is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Claims the lines of a batch.
    ///
    /// # Errors
    /// `InFlight` if another batch holds one of these ids. Nothing is claimed in that case.
    pub fn claim(&self, ids: &[Option<u128>]) -> Result<Claim, InFlight> {
        let mut state = self.lock();
        let mut claim = Claim::default();
        let mut seen_here: HashSet<u128> = HashSet::with_capacity(ids.len());
        for (index, id) in ids.iter().enumerate() {
            let Some(id) = id else {
                claim.send.push(index);
                continue;
            };
            if state.delivered.contains(id) || !seen_here.insert(*id) {
                claim.suppressed += 1;
            } else if state.in_flight.contains(id) {
                return Err(InFlight);
            } else {
                claim.send.push(index);
            }
        }
        for index in &claim.send {
            if let Some(Some(id)) = ids.get(*index) {
                state.in_flight.insert(*id);
            }
        }
        Ok(claim)
    }

    /// Ends a claim. Ids are remembered only if every record of the batch was acknowledged.
    pub fn finish(&self, ids: &[Option<u128>], claim: &Claim, delivered: bool) {
        let mut state = self.lock();
        for index in &claim.send {
            if let Some(Some(id)) = ids.get(*index) {
                state.in_flight.remove(id);
                if delivered {
                    self.remember(&mut state, *id);
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_is_suppressed_after_delivery() {
        let recent = RecentIds::new(10);
        let ids = [Some(1), Some(2)];
        let first = recent.claim(&ids).expect("claim");
        assert_eq!(first.send, [0, 1]);
        recent.finish(&ids, &first, true);
        let retry = recent.claim(&ids).expect("claim");
        assert!(retry.send.is_empty());
        assert_eq!(retry.suppressed, 2);
    }

    #[test]
    fn a_failed_batch_can_be_sent_again() {
        let recent = RecentIds::new(10);
        let ids = [Some(1)];
        let first = recent.claim(&ids).expect("claim");
        recent.finish(&ids, &first, false);
        assert_eq!(recent.claim(&ids).expect("claim").send, [0]);
    }

    #[test]
    fn a_line_without_an_id_is_never_suppressed() {
        let recent = RecentIds::new(10);
        let ids = [None, None];
        let first = recent.claim(&ids).expect("claim");
        recent.finish(&ids, &first, true);
        assert_eq!(recent.claim(&ids).expect("claim").send, [0, 1]);
    }

    #[test]
    fn the_same_id_twice_in_one_batch_is_sent_once() {
        let recent = RecentIds::new(10);
        let claim = recent.claim(&[Some(7), Some(7)]).expect("claim");
        assert_eq!(claim.send, [0]);
        assert_eq!(claim.suppressed, 1);
    }

    #[test]
    fn memory_is_bounded_and_forgets_the_oldest() {
        let recent = RecentIds::new(3);
        recent.seed(1..=5);
        assert_eq!(recent.len(), 3);
        assert_eq!(recent.claim(&[Some(1)]).expect("claim").send, [0]);
        assert_eq!(recent.claim(&[Some(5)]).expect("claim").suppressed, 1);
    }

    #[test]
    fn a_retry_is_refused_while_the_first_attempt_is_in_flight() {
        let recent = RecentIds::new(10);
        let ids = [Some(9)];
        let first = recent.claim(&ids).expect("claim");
        assert_eq!(recent.claim(&[Some(8), Some(9)]).err(), Some(InFlight));
        // A refused batch claims nothing, so its other ids stay free.
        assert_eq!(recent.claim(&[Some(8)]).expect("claim").send, [0]);
        recent.finish(&ids, &first, true);
        assert_eq!(recent.claim(&ids).expect("claim").suppressed, 1);
    }

    #[test]
    fn a_failed_first_attempt_frees_its_ids_for_the_retry() {
        let recent = RecentIds::new(10);
        let ids = [Some(9)];
        let first = recent.claim(&ids).expect("claim");
        recent.finish(&ids, &first, false);
        assert_eq!(recent.claim(&ids).expect("claim").send, [0]);
    }
}
