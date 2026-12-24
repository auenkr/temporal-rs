//! Task categories and keys (`go/service/history/tasks`).

use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};

use chrono::DateTime;

use crate::error::{PersistenceError, Result};
use crate::time::Time;

pub const CATEGORY_ID_TRANSFER: i32 = 1;
pub const CATEGORY_ID_TIMER: i32 = 2;
pub const CATEGORY_ID_REPLICATION: i32 = 3;
pub const CATEGORY_ID_VISIBILITY: i32 = 4;
pub const CATEGORY_ID_ARCHIVAL: i32 = 5;
pub const CATEGORY_ID_MEMORY_TIMER: i32 = 6;
pub const CATEGORY_ID_OUTBOUND: i32 = 7;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CategoryType {
    Immediate,
    Scheduled,
}

/// IDs are persisted. Do not change them.
#[derive(Clone, Copy, Debug)]
pub struct Category {
    pub id: i32,
    pub category_type: CategoryType,
    pub name: &'static str,
}

impl Category {
    pub const fn new(id: i32, category_type: CategoryType, name: &'static str) -> Self {
        Self {
            id,
            category_type,
            name,
        }
    }

    pub const TRANSFER: Self = Self::new(CATEGORY_ID_TRANSFER, CategoryType::Immediate, "transfer");
    pub const TIMER: Self = Self::new(CATEGORY_ID_TIMER, CategoryType::Scheduled, "timer");
    pub const REPLICATION: Self = Self::new(
        CATEGORY_ID_REPLICATION,
        CategoryType::Immediate,
        "replication",
    );
    pub const VISIBILITY: Self = Self::new(
        CATEGORY_ID_VISIBILITY,
        CategoryType::Immediate,
        "visibility",
    );
    pub const ARCHIVAL: Self = Self::new(CATEGORY_ID_ARCHIVAL, CategoryType::Scheduled, "archival");
    pub const MEMORY_TIMER: Self = Self::new(
        CATEGORY_ID_MEMORY_TIMER,
        CategoryType::Scheduled,
        "memory-timer",
    );
    pub const OUTBOUND: Self = Self::new(CATEGORY_ID_OUTBOUND, CategoryType::Immediate, "outbound");
}

impl PartialEq for Category {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for Category {}
impl PartialOrd for Category {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Category {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.id.cmp(&other.id)
    }
}
impl Hash for Category {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl fmt::Display for Category {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(id:{}, type:{:?})",
            self.name, self.id, self.category_type
        )
    }
}

/// The categories a server processes. Archival is added only if it is configured.
#[derive(Clone, Debug)]
pub struct CategoryRegistry {
    categories: BTreeMap<i32, Category>,
}

impl Default for CategoryRegistry {
    fn default() -> Self {
        let categories = [
            Category::TRANSFER,
            Category::TIMER,
            Category::VISIBILITY,
            Category::REPLICATION,
            Category::MEMORY_TIMER,
            Category::OUTBOUND,
        ];
        Self {
            categories: categories.into_iter().map(|c| (c.id, c)).collect(),
        }
    }
}

impl CategoryRegistry {
    /// Panics if the ID is taken.
    pub fn add(&mut self, category: Category) {
        if let Some(old) = self.categories.insert(category.id, category) {
            panic!(
                "category id: {} has already been defined as type {:?} and name {}",
                old.id, old.category_type, old.name
            );
        }
    }

    pub fn get(&self, id: i32) -> Option<Category> {
        self.categories.get(&id).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = Category> + '_ {
        self.categories.values().copied()
    }
}

/// Position of a task in its queue: ordered by fire time, then by task ID. Immediate queues use the
/// epoch as fire time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub fire_time: Time,
    pub task_id: i64,
}

impl Key {
    pub const MIN: Self = Self::new(DateTime::UNIX_EPOCH, 0);
    pub const MAX: Self = Self::new(DateTime::from_timestamp_nanos(i64::MAX), i64::MAX);

    pub const fn new(fire_time: Time, task_id: i64) -> Self {
        Self { fire_time, task_id }
    }

    pub const fn immediate(task_id: i64) -> Self {
        Self::new(DateTime::UNIX_EPOCH, task_id)
    }

    fn unix_nanos(self) -> i64 {
        self.fire_time.timestamp_nanos_opt().unwrap_or(i64::MIN)
    }

    pub fn validate(self) -> Result<()> {
        let nanos = self.unix_nanos();
        if nanos < 0 {
            return Err(PersistenceError::Internal(format!(
                "task key fire time must have unix nano value >= 0, got {nanos}"
            )));
        }
        if self.task_id < 0 {
            return Err(PersistenceError::Internal(format!(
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
    use crate::time;

    const MAX: i64 = i64::MAX;

    fn key(nanos: i64, task_id: i64) -> Key {
        Key::new(DateTime::from_timestamp_nanos(nanos), task_id)
    }

    #[test]
    fn validate() {
        assert!(key(0, 0).validate().is_ok());
        assert!(key(MAX, MAX).validate().is_ok());
        assert!(key(12345, 678).validate().is_ok());
        assert!(Key::new(time::zero(), 0).validate().is_err());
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

    #[test]
    fn registry() {
        let mut registry = CategoryRegistry::default();
        assert_eq!(registry.iter().count(), 6);
        assert_eq!(registry.get(5), None);
        registry.add(Category::ARCHIVAL);
        assert_eq!(registry.get(5), Some(Category::ARCHIVAL));
        assert_eq!(Category::TIMER.to_string(), "timer(id:2, type:Scheduled)");
    }

    #[test]
    #[should_panic(expected = "category id: 1 has already been defined")]
    fn duplicate_category() {
        CategoryRegistry::default().add(Category::TRANSFER);
    }
}
