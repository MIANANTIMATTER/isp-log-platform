//! The latest reading of every series, with a hard cap on how many series exist.
//!
//! Counters (`_total`) are read as differences between two readings. A drop means the process restarted:
//! the new reading becomes the baseline, and the interval has no difference rather than a false silence or
//! a false burst. A counter series that first appears in a later answer of a service started at 0 since
//! the answer before, so its whole value is its increase. In a service's first answer, values are history
//! and only become the baseline.

use std::collections::{HashMap, HashSet};

use crate::parse::Sample;

/// One series: a target, a metric name and sorted labels.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeriesKey {
    /// The service that exposed it.
    pub target: String,
    /// Metric name.
    pub name: String,
    /// Labels, sorted by name.
    pub labels: Vec<(String, String)>,
}

/// The state of one series.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reading {
    /// The latest value.
    pub value: f64,
    /// The value before it, if this is not the first reading.
    pub previous: Option<f64>,
    /// When the latest value was read, in milliseconds since the epoch.
    pub at_ms: i64,
    /// True if the latest reading of a counter was lower than the one before.
    pub restarted: bool,
}

impl Reading {
    /// How much a counter rose since the previous reading. `None` on the first reading and after a restart.
    #[must_use]
    pub fn increase(&self) -> Option<f64> {
        match self.previous {
            Some(previous) if !self.restarted => Some(self.value - previous),
            _ => None,
        }
    }
}

/// Totals of one update.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UpdateCounts {
    /// Series stored or refreshed.
    pub stored: u64,
    /// New series refused because the store is full.
    pub refused: u64,
    /// Counters that went down, meaning their process restarted.
    pub restarts: u64,
}

/// Every series, bounded.
#[derive(Debug, Default)]
pub struct Store {
    max_series: usize,
    series: HashMap<SeriesKey, Reading>,
    answered: HashSet<String>,
}

fn is_counter(name: &str) -> bool {
    name.ends_with("_total")
}

impl Store {
    /// Holds at most `max_series` series.
    #[must_use]
    pub fn new(max_series: usize) -> Self {
        Self {
            max_series: max_series.max(1),
            series: HashMap::new(),
            answered: HashSet::new(),
        }
    }

    /// Stores one scrape of `target`.
    pub fn update(&mut self, target: &str, samples: Vec<Sample>, at_ms: i64) -> UpdateCounts {
        let mut counts = UpdateCounts::default();
        let answered_before = self.answered.contains(target);
        for sample in samples {
            let key = SeriesKey {
                target: target.to_owned(),
                name: sample.name,
                labels: sample.labels,
            };
            if let Some(reading) = self.series.get_mut(&key) {
                let restarted = is_counter(&key.name) && sample.value < reading.value;
                counts.restarts += u64::from(restarted);
                *reading = Reading {
                    value: sample.value,
                    previous: Some(reading.value),
                    at_ms,
                    restarted,
                };
                counts.stored += 1;
            } else if self.series.len() < self.max_series {
                let previous = (answered_before && is_counter(&key.name)).then_some(0.0);
                self.series.insert(
                    key,
                    Reading {
                        value: sample.value,
                        previous,
                        at_ms,
                        restarted: false,
                    },
                );
                counts.stored += 1;
            } else {
                counts.refused += 1;
            }
        }
        if !answered_before {
            self.answered.insert(target.to_owned());
        }
        counts
    }

    /// The reading of one series.
    #[must_use]
    pub fn get(&self, key: &SeriesKey) -> Option<&Reading> {
        self.series.get(key)
    }

    /// Every series of `name` from `target`.
    pub fn find<'a>(
        &'a self,
        target: &'a str,
        name: &'a str,
    ) -> impl Iterator<Item = (&'a SeriesKey, &'a Reading)> + 'a {
        self.series
            .iter()
            .filter(move |(key, _)| key.target == target && key.name == name)
    }

    /// Every series.
    pub fn iter(&self) -> impl Iterator<Item = (&SeriesKey, &Reading)> {
        self.series.iter()
    }

    /// Series held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.series.len()
    }

    /// True if no series is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn sample(name: &str, value: f64) -> Sample {
        Sample {
            name: name.to_owned(),
            labels: vec![("device_id".to_owned(), "dev-1".to_owned())],
            value,
        }
    }

    fn key(name: &str) -> SeriesKey {
        SeriesKey {
            target: "worker".to_owned(),
            name: name.to_owned(),
            labels: vec![("device_id".to_owned(), "dev-1".to_owned())],
        }
    }

    #[test]
    fn a_counter_is_read_as_a_difference() {
        let mut store = Store::new(10);
        store.update("worker", vec![sample("lines_total", 100.0)], 1);
        assert_eq!(
            store.get(&key("lines_total")).expect("first").increase(),
            None
        );
        store.update("worker", vec![sample("lines_total", 130.0)], 2);
        let reading = store.get(&key("lines_total")).expect("second");
        assert_eq!(reading.increase(), Some(30.0));
        assert_eq!(reading.at_ms, 2);
    }

    #[test]
    fn a_counter_that_drops_is_a_restart_not_silence() {
        let mut store = Store::new(10);
        store.update("worker", vec![sample("lines_total", 500.0)], 1);
        let counts = store.update("worker", vec![sample("lines_total", 7.0)], 2);
        assert_eq!(counts.restarts, 1);
        let reading = store.get(&key("lines_total")).expect("restart");
        assert!(reading.restarted);
        assert_eq!(reading.increase(), None);
        // The next reading counts from the new baseline.
        store.update("worker", vec![sample("lines_total", 10.0)], 3);
        assert_eq!(
            store.get(&key("lines_total")).expect("after").increase(),
            Some(3.0)
        );
    }

    #[test]
    fn a_counter_that_appears_later_counts_from_zero_but_history_does_not() {
        let mut store = Store::new(10);
        store.update("worker", vec![sample("a_total", 900.0)], 1);
        assert_eq!(
            store.get(&key("a_total")).expect("history").increase(),
            None
        );
        store.update(
            "worker",
            vec![
                sample("a_total", 900.0),
                sample("b_total", 5.0),
                sample("c_gauge", 5.0),
            ],
            2,
        );
        assert_eq!(
            store.get(&key("b_total")).expect("new").increase(),
            Some(5.0)
        );
        assert_eq!(store.get(&key("c_gauge")).expect("gauge").increase(), None);
    }

    #[test]
    fn a_gauge_that_drops_is_just_a_lower_value() {
        let mut store = Store::new(10);
        store.update("worker", vec![sample("lag_records", 50.0)], 1);
        let counts = store.update("worker", vec![sample("lag_records", 0.0)], 2);
        assert_eq!(counts.restarts, 0);
        assert!(!store.get(&key("lag_records")).expect("gauge").restarted);
    }

    #[test]
    fn new_series_beyond_the_cap_are_refused_and_old_ones_still_update() {
        let mut store = Store::new(2);
        let counts = store.update(
            "worker",
            vec![
                sample("a_total", 1.0),
                sample("b_total", 1.0),
                sample("c_total", 1.0),
            ],
            1,
        );
        assert_eq!((counts.stored, counts.refused), (2, 1));
        let counts = store.update("worker", vec![sample("a_total", 2.0)], 2);
        assert_eq!((counts.stored, counts.refused), (1, 0));
        assert_eq!(store.len(), 2);
    }
}
