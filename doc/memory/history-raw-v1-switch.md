# RawHistory V1 branch-switch takeover

Actions run 52068915562, job 160998972773, passed at `3cc2118d`. Go confirmed both switches before the mixed lane. For both APIs Rust resumed branch 0 while fresh reads saw branch 1; Go resumed branch 1 while fresh reads saw branch 0. Each saved stream delivered events 3–5 exactly once. No Rust change was required.

Earlier V1 handoffs kept the current index unchanged. The shared switch fixture now saves independent direct V1 and V2 cursors before changing that index. Pinned Go rejects a completely unspecified V1 range, so request start ID 1 and let the execution supply the end. V1 normalizes to inclusive `[1,5]`, V2 to exclusive `(0,6)`. Both must keep the original execution identity and version histories while advancing to the terminal page.

The Go control precedes the mixed lane. After each takeover verify the new default history independently, then the old cursor's events 3–5 exactly once after the pre-switch batch 1–2, including the divergent persisted bytes. Both branches remain present; this does not exercise pruning.
