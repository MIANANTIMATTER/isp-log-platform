//! A watchdog for Kafka client calls that must return, and in rare cases do not.
//!
//! When the broker restarts during a transaction, a call into the client can block forever: it returns
//! neither an error nor at its timeout (Step 1.10b1, D-39). The worker marks each such call with a
//! deadline. If one is overdue, the process exits, and systemd restarts it. That is safe: output and
//! offsets are committed together, so the new process aborts the old transaction and resumes from the
//! committed offsets (ADR 0021).

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

/// A call, its deadline and its limit.
/// A call, its deadline, its limit and when it started.
type Mark = (&'static str, Instant, Duration, Instant);
/// Per thread: its name and its marks, innermost last.
type Marks = HashMap<ThreadId, (String, Vec<Mark>)>;

/// The calls in progress, per thread, and when each must have returned (Step 1.10d: the worker's commit
/// runs on its own thread while the main thread polls, so each thread keeps its own marks). A thread's marks
/// form a stack, so a call marked inside another, such as the wait for an open transaction inside `poll`,
/// restores the outer mark when it returns. The outer call then gets its full limit again from that moment,
/// so a long but allowed inner wait does not make it look overdue.
pub struct Watch {
    current: Mutex<Marks>,
}

/// The worker's watch.
pub static WATCH: LazyLock<Watch> = LazyLock::new(Watch::new);

/// Clears the mark when the call returns, however it returns. It stays on the thread that made it.
pub struct Guard<'a> {
    watch: &'a Watch,
    thread: ThreadId,
    _not_send: PhantomData<*const ()>,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        let mut marks = self
            .watch
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some((_, stack)) = marks.get_mut(&self.thread) {
            stack.pop();
            if let Some((_, deadline, limit, _)) = stack.last_mut() {
                *deadline = (*deadline).max(Instant::now() + *limit);
            } else {
                marks.remove(&self.thread);
            }
        }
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
            current: Mutex::new(HashMap::new()),
        }
    }

    /// Marks the start of `call` on this thread, which must return within `limit`.
    #[must_use]
    pub fn enter(&self, call: &'static str, limit: Duration) -> Guard<'_> {
        let current = std::thread::current();
        let thread = current.id();
        let now = Instant::now();
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(thread)
            .or_insert_with(|| (current.name().unwrap_or("unnamed").to_owned(), Vec::new()))
            .1
            .push((call, now + limit, limit, now));
        Guard {
            watch: self,
            thread,
            _not_send: PhantomData,
        }
    }

    /// The most overdue call in progress on any thread, judged by each thread's innermost mark, and how long
    /// past its deadline it is at `now`.
    #[must_use]
    pub fn overdue_at(&self, now: Instant) -> Option<(&'static str, Duration)> {
        let marks = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        marks
            .values()
            .filter_map(|(_, stack)| stack.last())
            .filter(|(_, deadline, _, _)| now > *deadline)
            .map(|(call, deadline, _, _)| (*call, now - *deadline))
            .max_by_key(|(_, late)| *late)
    }

    /// Each thread's innermost call in progress and how long it has run at `now`, by thread name. For
    /// diagnostics (Step 1.12c: the kafka-restart stall).
    #[must_use]
    pub fn snapshot(&self, now: Instant) -> Vec<(String, &'static str, Duration)> {
        let marks = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out: Vec<(String, &'static str, Duration)> = marks
            .values()
            .filter_map(|(name, stack)| {
                stack.last().map(|(call, _, _, started)| {
                    (name.clone(), *call, now.saturating_duration_since(*started))
                })
            })
            .collect();
        out.sort();
        out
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

    #[test]
    fn each_thread_keeps_its_own_mark() {
        // Step 1.10d: a short poll on the main thread must neither hide nor clear the commit thread's mark.
        let watch = Watch::new();
        let start = Instant::now();
        let (marked, release) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _commit = watch.enter("commit_transaction", Duration::from_secs(60));
                marked.wait();
                release.wait();
            });
            marked.wait();
            drop(watch.enter("poll", Duration::from_secs(1)));
            let late = watch.overdue_at(start + Duration::from_secs(75));
            assert!(matches!(late, Some(("commit_transaction", _))), "{late:?}");
            release.wait();
        });
        assert_eq!(watch.overdue_at(start + Duration::from_secs(75)), None);
    }

    #[test]
    fn an_inner_mark_restores_the_outer_one() {
        let watch = Watch::new();
        let start = Instant::now();
        let poll = watch.enter("poll", Duration::from_secs(1));
        let wait = watch.enter("wait_for_commit", Duration::from_secs(600));
        // The longer inner deadline applies while the inner call runs.
        assert_eq!(watch.overdue_at(start + Duration::from_secs(30)), None);
        drop(wait);
        assert!(matches!(
            watch.overdue_at(start + Duration::from_secs(30)),
            Some(("poll", _))
        ));
        drop(poll);
        assert_eq!(watch.overdue_at(start + Duration::from_secs(30)), None);
    }

    #[test]
    fn after_a_long_inner_wait_the_outer_call_gets_its_limit_again() {
        let watch = Watch::new();
        let poll = watch.enter("poll", Duration::from_millis(200));
        let wait = watch.enter("wait_for_open_transaction", Duration::from_secs(600));
        std::thread::sleep(Duration::from_millis(400));
        drop(wait);
        // The poll's first deadline has passed, but it restarted when the wait returned.
        assert_eq!(watch.overdue_at(Instant::now()), None);
        drop(poll);
    }
}
