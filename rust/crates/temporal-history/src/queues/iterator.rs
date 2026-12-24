//! Loads the tasks of a range page by page (`iterator.go`).

use std::collections::VecDeque;

use async_trait::async_trait;

use super::Range;
use crate::error::Result;
use crate::tasks::{Key, Task};

/// Tasks in ascending order and the token for the next page, empty if there is none.
#[derive(Debug, Default)]
pub struct Page {
    pub tasks: Vec<Task>,
    pub next_token: Vec<u8>,
}

/// Where a queue reads its tasks from (`PaginationFnProvider`).
#[async_trait]
pub trait TaskSource: Send + Sync {
    /// An empty token asks for the first page of the range. Later calls pass the same range.
    async fn page(&self, range: Range, token: Vec<u8>) -> Result<Page>;
}

#[derive(Debug)]
struct Paging {
    range: Range,
    loaded: VecDeque<Task>,
    /// `None` before the first page.
    token: Option<Vec<u8>>,
}

#[derive(Debug)]
pub struct Iterator {
    remaining: Range,
    /// Created by the first call of [`Self::next`], so that creating an iterator loads nothing.
    paging: Option<Paging>,
}

impl Iterator {
    pub fn new(range: Range) -> Self {
        Self {
            remaining: range,
            paging: None,
        }
    }

    /// `None` at the end of the range. After an error the next call starts again behind the last
    /// task that was returned.
    pub async fn next(&mut self, source: &dyn TaskSource) -> Result<Option<Task>> {
        loop {
            let paging = self.paging.get_or_insert_with(|| Paging {
                range: self.remaining,
                loaded: VecDeque::new(),
                token: None,
            });
            if let Some(task) = paging.loaded.pop_front() {
                self.remaining.min = task.key().next();
                return Ok(Some(task));
            }
            let token = match &paging.token {
                None => Vec::new(),
                Some(token) if token.is_empty() => return Ok(None),
                Some(token) => token.clone(),
            };
            match source.page(paging.range, token).await {
                Ok(page) => {
                    paging.loaded = page.tasks.into();
                    paging.token = Some(page.next_token);
                }
                Err(error) => {
                    self.paging = None;
                    return Err(error);
                }
            }
        }
    }

    /// The part of the range that has not been returned.
    pub fn range(&self) -> Range {
        self.remaining
    }

    /// Panics if the key is outside of the remaining range.
    pub fn split(self, key: Key) -> (Self, Self) {
        let (left, right) = self.remaining.split(key);
        (Self::new(left), Self::new(right))
    }

    /// Panics if there is a gap between the remaining ranges.
    pub fn merge(self, other: Self) -> Self {
        Self::new(self.remaining.merge(&other.remaining))
    }

    /// A new iterator for what remains.
    pub fn restart(&self) -> Self {
        Self::new(self.remaining)
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Pages, key, namespace_task, range};
    use super::*;
    use crate::error::Error;

    fn page(ids: &[i64], token: &[u8]) -> Result<Page> {
        Ok(Page {
            tasks: ids.iter().map(|id| namespace_task("ns", *id)).collect(),
            next_token: token.to_vec(),
        })
    }

    #[tokio::test]
    async fn pages() {
        let source = Pages::new([page(&[3, 5], &[1]), page(&[], &[2]), page(&[9], &[])]);
        let mut iterator = Iterator::new(range(0, 10));
        assert!(source.calls().is_empty());
        for id in [3, 5, 9] {
            let task = iterator.next(&source).await.unwrap().unwrap();
            assert_eq!(task.key(), key(id));
            assert_eq!(iterator.range(), range(id + 1, 10));
        }
        assert!(iterator.next(&source).await.unwrap().is_none());
        assert!(iterator.next(&source).await.unwrap().is_none());
        // The range stays the one the paging started with.
        assert_eq!(
            source.calls(),
            [
                (range(0, 10), vec![]),
                (range(0, 10), vec![1]),
                (range(0, 10), vec![2])
            ]
        );
    }

    #[tokio::test]
    async fn starts_again_after_an_error() {
        let source = Pages::new([
            page(&[3], &[1]),
            Err(Error::unavailable("try again")),
            page(&[6], &[]),
        ]);
        let mut iterator = Iterator::new(range(0, 10));
        assert!(iterator.next(&source).await.unwrap().is_some());
        assert_eq!(
            iterator.next(&source).await.unwrap_err(),
            Error::unavailable("try again")
        );
        assert_eq!(iterator.range(), range(4, 10));
        assert!(iterator.next(&source).await.unwrap().is_some());
        assert_eq!(source.calls()[2], (range(4, 10), vec![]));
    }

    #[tokio::test]
    async fn split_merge_and_restart_drop_loaded_tasks() {
        let source = Pages::new([page(&[3, 5], &[]), page(&[5], &[])]);
        let mut iterator = Iterator::new(range(0, 10));
        iterator.next(&source).await.unwrap();
        let mut again = iterator.restart();
        assert_eq!(again.range(), range(4, 10));
        assert_eq!(
            again.next(&source).await.unwrap().unwrap().key(),
            key(5)
        );
        let (left, right) = iterator.split(key(7));
        assert_eq!((left.range(), right.range()), (range(4, 7), range(7, 10)));
        assert_eq!(right.merge(left).range(), range(4, 10));
    }
}
