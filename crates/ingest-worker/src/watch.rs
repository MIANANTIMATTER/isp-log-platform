//! A watchdog for Kafka client calls that must return, and in rare cases do not.
//!
//! When the broker restarts during a transaction, a call into the client can block forever: it returns
//! neither an error nor at its timeout (Step 1.10b1, D-39). The worker marks each such call with a
//! deadline. If one is overdue, the process exits, and systemd restarts it. That is safe: output and
//! offsets are committed together, so the new process aborts the old transaction and resumes from the
//! committed offsets (ADR 0021).

use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The call in progress and when it must have returned.
pub struct Watch {
    current: Mutex<Option<(&'static str, Instant)>>,
}

/// The worker's watch.
pub static WATCH: LazyLock<Watch> = LazyLock::new(Watch::new);

/// Clears the mark when the call returns, however it returns.
pub struct Guard<'a>(&'a Watch);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        *self
            .0
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }
}

impl Default for Watch {
    fn default() -> Self {
        Self::new()
    }
}

impl Watch {
    /// A watch with no call in progress.
    #[must_use]
    pub fn new() -> Self {
        Self {
            current: Mutex::new(None),
        }
    }

    /// Marks the start of `call`, which must return within `limit`.
    #[must_use]
    pub fn enter(&self, call: &'static str, limit: Duration) -> Guard<'_> {
        *self.current.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((call, Instant::now() + limit));
        Guard(self)
    }

    /// The call in progress and how long past its deadline it is, if it is overdue at `now`.
    #[must_use]
    pub fn overdue_at(&self, now: Instant) -> Option<(&'static str, Duration)> {
        let current = *self.current.lock().unwrap_or_else(PoisonError::into_inner);
        current.and_then(|(call, deadline)| (now > deadline).then(|| (call, now - deadline)))
    }
}

/// Marks a call on the worker's watch.
#[must_use]
pub fn enter(call: &'static str, limit: Duration) -> Guard<'static> {
    WATCH.enter(call, limit)
}

/// Starts the thread that ends the process when a call is overdue.
pub fn spawn_watchdog(every: Duration) {
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(every);
            if let Some((call, late)) = WATCH.overdue_at(Instant::now()) {
                eprintln!(
                    "isp-ingest-worker: {call} has not returned {} s after its deadline; exiting so that \
                     the service restarts and resumes from the committed offsets",
                    late.as_secs()
                );
                std::process::exit(1);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_is_overdue_only_after_its_deadline_and_only_while_it_runs() {
        let watch = Watch::new();
        let start = Instant::now();
        assert_eq!(watch.overdue_at(start), None);
        let guard = watch.enter("commit_transaction", Duration::from_secs(60));
        assert_eq!(watch.overdue_at(start + Duration::from_secs(30)), None);
        let late = watch.overdue_at(start + Duration::from_secs(75));
        assert!(matches!(late, Some(("commit_transaction", d)) if d >= Duration::from_secs(14)));
        drop(guard);
        assert_eq!(watch.overdue_at(start + Duration::from_secs(75)), None);
    }
}
