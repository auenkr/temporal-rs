//! What a slice covers (`range.go`, `scope.go`).

use crate::error::{Error, Result};
use crate::tasks::predicates::Predicate;
use crate::tasks::{Key, Task};

/// Keys from `min` up to but not including `max`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub min: Key,
    pub max: Key,
}

impl Range {
    /// Panics if `min` is larger than `max`.
    pub fn new(min: Key, max: Key) -> Self {
        assert!(
            min <= max,
            "invalid task range, min {min:?} is larger than max {max:?}"
        );
        Self { min, max }
    }

    /// For ranges that come from outside this process.
    pub fn try_new(min: Key, max: Key) -> Result<Self> {
        if min > max {
            return Err(Error::Deserialization(format!(
                "invalid task range, min {min:?} is larger than max {max:?}"
            )));
        }
        Ok(Self { min, max })
    }

    pub fn is_empty(&self) -> bool {
        self.min == self.max
    }

    pub fn contains(&self, key: Key) -> bool {
        self.min <= key && key < self.max
    }

    pub fn contains_range(&self, other: &Self) -> bool {
        self.min <= other.min && self.max >= other.max
    }

    pub fn can_split(&self, key: Key) -> bool {
        self.min <= key && key <= self.max
    }

    /// Panics if the key is outside of the range.
    pub fn split(&self, key: Key) -> (Self, Self) {
        assert!(
            self.can_split(key),
            "Unable to split range {self:?} at {key:?}"
        );
        (Self::new(self.min, key), Self::new(key, self.max))
    }

    /// Whether the ranges overlap or touch.
    pub fn can_merge(&self, other: &Self) -> bool {
        self.min <= other.max && self.max >= other.min
    }

    /// Panics if there is a gap between the ranges.
    pub fn merge(&self, other: &Self) -> Self {
        assert!(
            self.can_merge(other),
            "Unable to merge range {self:?} with incoming range {other:?}"
        );
        self.span(other)
    }

    /// The smallest range that contains both.
    pub fn span(&self, other: &Self) -> Self {
        Self::new(self.min.min(other.min), self.max.max(other.max))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Scope {
    pub range: Range,
    pub predicate: Predicate,
}

impl Scope {
    pub fn new(range: Range, predicate: Predicate) -> Self {
        Self { range, predicate }
    }

    pub fn contains(&self, task: &Task) -> bool {
        self.range.contains(task.key()) && self.predicate.test(task)
    }

    /// Panics if the key is outside of the range.
    pub fn split_by_range(&self, key: Key) -> (Self, Self) {
        let (left, right) = self.range.split(key);
        (
            Self::new(left, self.predicate.clone()),
            Self::new(right, self.predicate.clone()),
        )
    }

    /// The parts that pass and fail the predicate.
    pub fn split_by_predicate(&self, predicate: &Predicate) -> (Self, Self) {
        let part = |p| Self::new(self.range, self.predicate.clone().and(p));
        (part(predicate.clone()), part(predicate.clone().negate()))
    }

    pub fn can_merge_by_range(&self, other: &Self) -> bool {
        self.range.can_merge(&other.range) && self.predicate == other.predicate
    }

    /// Panics if the predicates differ or there is a gap between the ranges.
    pub fn merge_by_range(&self, other: &Self) -> Self {
        assert!(
            self.can_merge_by_range(other),
            "Unable to merge scope with range {:?} with range {:?} by range",
            self.range,
            other.range
        );
        Self::new(self.range.merge(&other.range), self.predicate.clone())
    }

    /// Panics if the ranges differ.
    pub fn merge_by_predicate(&self, other: &Self) -> Self {
        assert!(
            self.range == other.range,
            "Unable to merge scope with range {:?} with range {:?} by predicate",
            self.range,
            other.range
        );
        Self::new(
            self.range,
            self.predicate.clone().or(other.predicate.clone()),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.range.is_empty() || matches!(self.predicate, Predicate::Empty)
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{key, namespace_task, range};
    use super::*;

    #[test]
    fn contains_and_empty() {
        let r = range(10, 20);
        assert!(!r.is_empty() && range(10, 10).is_empty());
        assert!(range(0, 0).is_empty() && !range(9, 10).is_empty());
        assert!(r.contains(key(10)) && r.contains(key(19)));
        assert!(!r.contains(key(9)) && !r.contains(key(20)));
        assert!(!range(10, 10).contains(key(10)));
        assert!(r.contains_range(&r) && r.contains_range(&range(12, 20)));
        assert!(!r.contains_range(&range(9, 12)) && !r.contains_range(&range(12, 21)));
        // An empty range at an edge is contained too.
        assert!(r.contains_range(&range(20, 20)));
    }

    #[test]
    #[should_panic(expected = "invalid task range")]
    fn reversed() {
        range(2, 1);
    }

    #[test]
    fn split_range() {
        let r = range(10, 20);
        assert!(r.can_split(key(10)) && r.can_split(key(20)));
        assert!(!r.can_split(key(9)) && !r.can_split(key(21)));
        assert_eq!(r.split(key(10)), (range(10, 10), r));
        assert_eq!(r.split(key(13)), (range(10, 13), range(13, 20)));
        assert_eq!(r.split(key(20)), (r, range(20, 20)));
    }

    #[test]
    fn merge_range() {
        let r = range(10, 20);
        for (other, want) in [
            (r, r),
            (range(0, 10), range(0, 20)),
            (range(20, 25), range(10, 25)),
            (range(0, 15), range(0, 20)),
            (range(15, 25), range(10, 25)),
            (range(0, 25), range(0, 25)),
            (range(12, 13), r),
        ] {
            assert!(r.can_merge(&other) && other.can_merge(&r));
            assert_eq!(r.merge(&other), want);
            assert_eq!(other.merge(&r), want);
        }
        assert!(!r.can_merge(&range(0, 9)) && !r.can_merge(&range(21, 25)));
        assert_eq!(r.span(&range(30, 40)), range(10, 40));
    }

    fn scope(min: i64, max: i64, ids: &[&str]) -> Scope {
        Scope::new(
            range(min, max),
            Predicate::namespace(ids.iter().copied()),
        )
    }

    #[test]
    fn scopes() {
        let s = scope(10, 20, &["a", "b"]);
        assert!(s.contains(&namespace_task("a", 10)));
        assert!(!s.contains(&namespace_task("c", 10)) && !s.contains(&namespace_task("a", 20)));
        assert_eq!(
            s.split_by_range(key(15)),
            (scope(10, 15, &["a", "b"]), scope(15, 20, &["a", "b"]))
        );
        let (pass, fail) = s.split_by_predicate(&Predicate::namespace(["b", "c"]));
        assert_eq!((pass, fail), (scope(10, 20, &["b"]), scope(10, 20, &["a"])));
        let (_, fail) = s.split_by_predicate(&Predicate::namespace(["a", "b"]));
        assert!(fail.is_empty());

        assert!(s.can_merge_by_range(&scope(20, 30, &["a", "b"])));
        assert!(!s.can_merge_by_range(&scope(21, 30, &["a", "b"])));
        assert!(!s.can_merge_by_range(&scope(20, 30, &["a"])));
        assert_eq!(
            s.merge_by_range(&scope(0, 10, &["a", "b"])),
            scope(0, 20, &["a", "b"])
        );
        assert_eq!(
            s.merge_by_predicate(&scope(10, 20, &["c"])),
            scope(10, 20, &["a", "b", "c"])
        );
    }
}
