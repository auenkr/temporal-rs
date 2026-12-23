//! Task categories, one per queue (`category.go`, `task_category_registry.go`).
// TODO(shared): replace with `temporal_persistence::tasks::Category` (M3).

use std::collections::BTreeMap;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CategoryType {
    /// Ordered by task ID.
    Immediate,
    /// Ordered by fire time.
    Scheduled,
}

/// The IDs are persisted. Do not change them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Category {
    id: i32,
    category_type: CategoryType,
    name: &'static str,
}

impl Category {
    pub const TRANSFER: Self = Self::new(1, CategoryType::Immediate, "transfer");
    pub const TIMER: Self = Self::new(2, CategoryType::Scheduled, "timer");
    pub const REPLICATION: Self = Self::new(3, CategoryType::Immediate, "replication");
    pub const VISIBILITY: Self = Self::new(4, CategoryType::Immediate, "visibility");
    pub const ARCHIVAL: Self = Self::new(5, CategoryType::Scheduled, "archival");
    /// Never persisted.
    pub const MEMORY_TIMER: Self = Self::new(6, CategoryType::Scheduled, "memory-timer");
    pub const OUTBOUND: Self = Self::new(7, CategoryType::Immediate, "outbound");

    pub const fn new(id: i32, category_type: CategoryType, name: &'static str) -> Self {
        Self {
            id,
            category_type,
            name,
        }
    }

    pub const fn id(self) -> i32 {
        self.id
    }

    pub const fn name(self) -> &'static str {
        self.name
    }

    pub const fn category_type(self) -> CategoryType {
        self.category_type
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

#[cfg(test)]
mod tests {
    use super::*;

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
    fn duplicate() {
        CategoryRegistry::default().add(Category::TRANSFER);
    }
}
