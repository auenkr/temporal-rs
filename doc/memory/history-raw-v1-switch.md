# RawHistory V1 branch-switch takeover

Earlier V1 handoffs kept the current index unchanged. The shared switch fixture now saves independent direct V1 and V2 cursors before changing that index. Pinned Go rejects a completely unspecified V1 range, so request start ID 1 and let the execution supply the end. V1 normalizes to inclusive `[1,5]`, V2 to exclusive `(0,6)`. Both must keep the original execution identity and version histories while advancing to the terminal page.

The Go control precedes the mixed lane. After each takeover verify the new default history independently, then the old cursor's events 3–5 exactly once after the pre-switch batch 1–2, including the divergent persisted bytes. Both branches remain present; this does not exercise pruning.
