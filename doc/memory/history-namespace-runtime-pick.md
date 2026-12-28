# M2 namespace peer inclusion check

The fetched M2 tip `16ab45feb25c641087dde906ca295adecaf8729a` still rejects nonempty peer lists at the History handler and local task executor. It already has service registration, replication clients, metadata and local recovery.

Pick `4e96d9ab9` for the five Rust files implementing peer delivery, outcome persistence, timer scheduling and dispatch. Pick `fc1c39ad2` for the matching comparisons and evidence if needed. This split replaces the earlier combined picks `3ea694709` and `fdc51a0bc`. Use one set only.

The complete Rust tree after the runtime pick matches `2b4071fbc` at Git tree `dbbe6436d7fc4fe3a9da9881a21b02f029d6289f`. [Run 52351973951](https://github.com/auenkr/temporal-rs/actions/runs/52351973951) passed single and dual peer backoff in both takeover directions on that tree. Changes on M2 since the previous base touched only unrelated scheduler evaluation code, its workflow and notes. No duplicate CI was dispatched for the split.
