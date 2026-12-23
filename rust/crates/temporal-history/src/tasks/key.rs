//! Position of a task in its queue (`key.go`).
// TODO(shared): replace with `temporal_persistence::tasks::Key` (M3).

use crate::error::{Error, Result};
use crate::time::{EPOCH, Time};
use chrono::DateTime;

/// Ordered by fire time, then by task ID. Immediate queues use [`EPOCH`] as fire time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub fire_time: Time,
    pub task_id: i64,
}

impl Key {
    pub const MIN: Self = Self::new(EPOCH, 0);
    pub const MAX: Self = Self::new(DateTime::from_timestamp_nanos(i64::MAX), i64::MAX);

    pub const fn new(fire_time: Time, task_id: i64) -> Self {
        Self { fire_time, task_id }
    }

    pub const fn immediate(task_id: i64) -> Self {
        Self::new(EPOCH, task_id)
    }

    fn unix_nanos(self) -> i64 {
        self.fire_time.timestamp_nanos_opt().unwrap_or(i64::MIN)
    }

    pub fn validate(self) -> Result<()> {
        let nanos = self.unix_nanos();
        if nanos < 0 {
            return Err(Error::internal(format!(
                "task key fire time must have unix nano value >= 0, got {nanos}"
            )));
        }
        if self.task_id < 0 {
            return Err(Error::internal(format!(
                "task key ID must >= 0, got {}",
                self.task_id
            )));
        }
        Ok(())
    }

    /// Panics at [`Key::MIN`].
    pub fn prev(self) -> Self {
        if self.task_id != 0 {
            return Self::new(self.fire_time, self.task_id - 1);
        }
        let nanos = self.unix_nanos();
        assert_ne!(nanos, 0, "Key encountered negative underflow");
        Self::new(DateTime::from_timestamp_nanos(nanos - 1), i64::MAX)
    }

    /// Panics at [`Key::MAX`].
    pub fn next(self) -> Self {
        if self.task_id != i64::MAX {
            return Self::new(self.fire_time, self.task_id + 1);
        }
        let nanos = self.unix_nanos();
        assert_ne!(nanos, i64::MAX, "Key encountered positive overflow");
        Self::new(DateTime::from_timestamp_nanos(nanos + 1), 0)
    }

    /// The distance between two keys. Panics if `subtrahend` is larger.
    pub fn distance_from(self, subtrahend: Self) -> Self {
        let mut task_id = self.task_id - subtrahend.task_id;
        let mut nanos = self.unix_nanos();
        if task_id < 0 {
            nanos -= 1;
            task_id += i64::MAX;
        }
        let subtrahend_nanos = subtrahend.unix_nanos();
        assert!(
            nanos >= subtrahend_nanos,
            "Task key Sub encountered underflow: self: {self:?}, subtrahend: {subtrahend:?}"
        );
        Self::new(
            DateTime::from_timestamp_nanos(nanos - subtrahend_nanos),
            task_id,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: i64 = i64::MAX;

    fn key(nanos: i64, task_id: i64) -> Key {
        Key::new(DateTime::from_timestamp_nanos(nanos), task_id)
    }

    #[test]
    fn validate() {
        assert!(key(0, 0).validate().is_ok());
        assert!(key(MAX, MAX).validate().is_ok());
        assert!(key(12345, 678).validate().is_ok());
        assert!(Key::new(crate::time::ZERO, 0).validate().is_err());
        assert!(key(1, -1).validate().is_err());
    }

    #[test]
    fn order() {
        let mut keys = vec![key(2, 0), key(1, 5), key(1, MAX), key(0, 7), key(1, 4)];
        keys.sort();
        assert_eq!(
            keys,
            [key(0, 7), key(1, 4), key(1, 5), key(1, MAX), key(2, 0)]
        );
        assert!(Key::MIN < keys[0] && Key::MAX > keys[4]);
    }

    #[test]
    fn prev() {
        assert_eq!(key(1, 1).prev(), key(1, 0));
        assert_eq!(key(1, 0).prev(), key(0, MAX));
        assert_eq!(key(0, MAX).prev(), key(0, MAX - 1));
        assert_eq!(key(MAX, 1).prev(), key(MAX, 0));
        assert_eq!(key(MAX, 0).prev(), key(MAX - 1, MAX));
        assert_eq!(key(MAX - 1, MAX).prev(), key(MAX - 1, MAX - 1));
    }

    #[test]
    fn next() {
        assert_eq!(key(0, MAX - 1).next(), key(0, MAX));
        assert_eq!(key(0, MAX).next(), key(1, 0));
        assert_eq!(key(1, 0).next(), key(1, 1));
        assert_eq!(key(MAX - 1, MAX - 1).next(), key(MAX - 1, MAX));
        assert_eq!(key(MAX - 1, MAX).next(), key(MAX, 0));
        assert_eq!(key(MAX, 0).next(), key(MAX, 1));
    }

    #[test]
    fn sub() {
        assert_eq!(Key::MAX.distance_from(key(0, MAX - 1)), key(MAX, 1));
        assert_eq!(Key::MAX.distance_from(key(0, MAX)), key(MAX, 0));
        assert_eq!(key(MAX, 1).distance_from(key(MAX, 0)), key(0, 1));
    }
}
