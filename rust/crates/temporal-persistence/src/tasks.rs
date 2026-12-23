//! Task categories and keys (`go/service/history/tasks`).

use std::hash::{Hash, Hasher};

use crate::time::{self, Time};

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub fire_time: Time,
    pub task_id: i64,
}

impl Key {
    pub fn new(fire_time: Time, task_id: i64) -> Self {
        Self { fire_time, task_id }
    }

    pub fn immediate(task_id: i64) -> Self {
        Self::new(time::epoch(), task_id)
    }
}
