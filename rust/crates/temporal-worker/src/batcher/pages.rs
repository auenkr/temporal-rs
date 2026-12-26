//! The pages that a batch works on. The next page is fetched before the executions of the one before
//! are done, so a page can be complete while an earlier one is not.

use std::{collections::VecDeque, vec};

use bytes::Bytes;

use super::Progress;

pub(crate) struct Page<Execution> {
    pub number: i64,
    pub next_token: Bytes,
    /// Those that no processor has got yet.
    pub targets: vec::IntoIter<Execution>,
    length: usize,
    successes: usize,
    errors: usize,
}

impl<Execution> Page<Execution> {
    pub fn new(number: i64, targets: Vec<Execution>, next_token: Bytes) -> Self {
        Self {
            number,
            next_token,
            length: targets.len(),
            targets: targets.into_iter(),
            successes: 0,
            errors: 0,
        }
    }

    pub fn has_next(&self) -> bool {
        !self.next_token.is_empty()
    }

    fn is_complete(&self) -> bool {
        self.successes + self.errors == self.length
    }
}

/// Never empty. The last page is the only one with targets that no processor has got.
pub(crate) struct Pages<Execution> {
    /// How many pages were dropped from the front.
    dropped: usize,
    pages: VecDeque<Page<Execution>>,
}

impl<Execution> Pages<Execution> {
    pub fn new(first: Page<Execution>) -> Self {
        Self {
            dropped: 0,
            pages: [first].into(),
        }
    }

    pub fn push(&mut self, page: Page<Execution>) {
        self.pages.push_back(page);
    }

    pub fn last(&mut self) -> &mut Page<Execution> {
        self.pages.back_mut().expect("there is always a page")
    }

    /// Identifies the last page in [`Self::record`].
    pub fn last_id(&self) -> usize {
        self.dropped + self.pages.len() - 1
    }

    /// Whether all targets of all pages are done.
    pub fn are_done(&self) -> bool {
        self.pages.iter().all(Page::is_complete)
    }

    /// Counts a target, and adds the pages that are now complete to the progress.
    pub fn record(&mut self, id: usize, success: bool, progress: &mut Progress) {
        let index = id - self.dropped;
        let page = &mut self.pages[index];
        if success {
            page.successes += 1;
        } else {
            page.errors += 1;
        }
        if !self.pages.range(..=index).all(Page::is_complete) {
            return;
        }
        let complete = self
            .pages
            .range(index..)
            .take_while(|page| page.is_complete());
        let mut end = index;
        for page in complete {
            progress.success_count += page.successes as i64;
            progress.error_count += page.errors as i64;
            progress.current_page = page.number + 1;
            progress.page_token = page.next_token.clone();
            end += 1;
        }
        // The last one stays, because it knows what comes next.
        let end = end.min(self.pages.len() - 1);
        self.pages.drain(..end);
        self.dropped += end;
    }
}
