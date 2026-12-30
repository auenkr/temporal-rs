//! The pages that a batch works on. The next page is fetched before the executions of the one before
//! are done, so a page can be complete while an earlier one is not.

use std::{collections::VecDeque, vec};

use bytes::Bytes;

use super::{Progress, targets::Target};

pub(super) struct Page {
    pub number: i64,
    pub next_token: Bytes,
    /// Those that no processor has got yet.
    pub targets: vec::IntoIter<Target>,
    length: usize,
    successes: usize,
    errors: usize,
}

impl Page {
    pub fn new(number: i64, targets: Vec<Target>, next_token: Bytes) -> Self {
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
pub(super) struct Pages {
    /// How many pages were dropped from the front.
    dropped: usize,
    pages: VecDeque<Page>,
}

impl Pages {
    pub fn new(first: Page) -> Self {
        Self {
            dropped: 0,
            pages: [first].into(),
        }
    }

    pub fn push(&mut self, page: Page) {
        self.pages.push_back(page);
    }

    pub fn last(&mut self) -> &mut Page {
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

#[test]
fn closing_target_checkpoint() {
    for (remaining, reported) in [(8, 10), (9, 11)] {
        let mut progress = Progress::default();
        let mut pages = Pages::new(Page::new(0, vec![Target::default(); 2], "saved".into()));
        pages.push(Page::new(1, vec![Target::default(); 2], "later".into()));
        pages.record(0, true, &mut progress);
        pages.record(0, true, &mut progress);
        pages.record(1, true, &mut progress);
        assert_eq!(progress.success_count, 2);
        assert_eq!(progress.current_page, 1);
        assert_eq!(progress.page_token, Bytes::from_static(b"saved"));
        drop(pages);

        let retry = Page::new(
            progress.current_page,
            vec![Target::default(); remaining],
            Bytes::new(),
        );
        let mut resumed = Pages::new(retry);
        for _ in 0..remaining {
            resumed.record(0, true, &mut progress);
        }
        assert_eq!(progress.success_count, reported);
        assert_eq!(progress.error_count, 0);
        assert!(progress.page_token.is_empty());
    }
}

#[test]
fn closing_target_gap() {
    let mut progress = Progress {
        total_estimate: 11,
        ..Default::default()
    };
    let page = |n, token| Page::new(n, vec![Target::default(); 2], Bytes::from_static(token));
    let mut pages = Pages::new(page(0, b"2"));
    pages.push(page(1, b"4"));
    pages.push(page(2, b"6"));
    for id in [0, 0, 1, 2, 2, 1] {
        pages.record(id, true, &mut progress);
        println!("prefix {}", serde_json::to_string(&progress).unwrap());
    }
    assert_eq!(progress.success_count, 6);
    assert_eq!(progress.current_page, 3);
}
