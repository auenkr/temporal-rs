# Optional CHASM signal backlinks

On Go 6f1263af4e13f70502187053004d4680d582e043, enable both CHASM and
`history.enableCHASMSignalBacklinks`. The signal API checks IsSignalRequested
before appending. MutableStateImpl stores request IDs in IncomingSignals
instead of signals_requested_sets, and removesignalmutablestate returns a
Noop update. Expect A/B/A to persist only events 3 and 4; repeated removal,
a fresh owner and B/A/A should leave both backlinks and DB version intact.
This is the opposite of default mode where A may be reused after removal.

The branch-specific workflow runs pinned Go first, including replacement by
Go and closed-run rejection. The Rust comparison only runs after that passes.
It checks decoded IncomingSignalData on forced reload, SQL execution and
node bytes, legacy set absence, full history, peer replacement and shard range.
Artifact: history-signal-backlinks. No runtime result yet.

Source risk: Rust temporal-chasm has incoming-signal helpers, but History's
external.rs currently inserts legacy request IDs and engine.rs actively
persists removal. Do not infer enabled-mode support from the default test.
The fixture does not exercise buffered signals or mixed-mode rolling upgrades.
