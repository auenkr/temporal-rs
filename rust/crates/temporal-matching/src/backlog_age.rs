//! Tracks the oldest task in a set of tasks.

use std::collections::BTreeMap;

/// Counts tasks by create time, in unix nanoseconds.
#[derive(Debug, Default)]
pub struct BacklogAgeTracker(BTreeMap<i64, i64>);

impl BacklogAgeTracker {
    /// Adds or removes tasks. Tasks without a create time are ignored.
    pub fn record(&mut self, create_time: Option<i64>, delta: i64) {
        let Some(create_time) = create_time else {
            return;
        };
        let count = self.0.get(&create_time).copied().unwrap_or(0) + delta;
        if count > 0 {
            self.0.insert(create_time, count);
        } else {
            self.0.remove(&create_time);
        }
    }

    /// The create time of the oldest task.
    pub fn oldest(&self) -> Option<i64> {
        self.0.first_key_value().map(|(time, _)| *time)
    }
}

/// The earlier of two times, ignoring absent ones.
pub fn min_time(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    a.into_iter().chain(b).min()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_the_oldest_task() {
        let mut b = BacklogAgeTracker::default();
        assert_eq!(b.oldest(), None);
        let (old, young) = (Some(1_000), Some(60_000));

        // Two tasks with the same create time are counted separately.
        b.record(young, 1);
        b.record(young, 1);
        assert_eq!(b.oldest(), young);
        b.record(old, 1);
        assert_eq!(b.oldest(), old);
        b.record(old, -1);
        assert_eq!(b.oldest(), young);
        b.record(young, -1);
        assert_eq!(b.oldest(), young, "one task with this time remains");
        b.record(young, -1);
        assert_eq!(b.oldest(), None);

        // Removing more than was added leaves no negative count behind.
        b.record(young, -1);
        b.record(young, 1);
        assert_eq!(b.oldest(), young);
        b.record(None, 1);
        assert_eq!(b.oldest(), young);
    }

    #[test]
    fn min_time_ignores_absent_times() {
        assert_eq!(min_time(None, None), None);
        assert_eq!(min_time(Some(1), None), Some(1));
        assert_eq!(min_time(None, Some(2)), Some(2));
        assert_eq!(min_time(Some(1), Some(2)), Some(1));
    }
}
