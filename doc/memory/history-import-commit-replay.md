# Commit-only reply loss with concurrent cold replay

Take `d80f60125` and `097a5532d` together on the integrated import fixture.
The fork audit is independent. The manual successor workflow still defaults
to acknowledged cross-language handoffs. Its lost_commit input now includes
all four pairs. The isolated push ran only the two same-language controls.

Earlier run 52194270465 omitted Rust to Rust and exercised sequential
duplicates. Live discovery run 52159485303 covered overlapping callers in
a different takeover fixture. Dual response loss allows six physical nodes.
Here both appends are acknowledged and only the final reply is dropped.

[Actions 52452024001](https://github.com/auenkr/temporal-rs/actions/runs/52452024001)
passed at `097a5532d4548ad5a83a1b7c0f13a1d32ec2d148` with Go pinned to
`6f1263af4e13f70502187053004d4680d582e043`. Rust to Rust job 162260212664
produced artifact 18116721020. Go to Go job 162260212879 produced 18115867037.

In each case History returned OK and SQL exposed one execution and four
nodes before relay shutdown. The caller got Unavailable with the original
token. After restart the direct History and Go Frontend AdminService calls
both emitted payloads before either result was delivered. Both returned nil
responses and AlreadyExists with `duplicate task, completing it`. Three
sequential replays returned the same status across another restart. Rust
replay PIDs were 33953 and 34150.

SQL checks required one execution, one current row pointing at that run,
record version 2, next event 6, write version 1 and stable execution, state,
current row and history digests. Both raw reads matched the four source
batches at nodes [1, 3, 4, 5]. The gate proves overlapping client calls,
without requiring simultaneous SQL execution. No production changes or
new cross-language concurrency runs.
