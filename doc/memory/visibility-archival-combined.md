# Combined filestore visibility filters

Pinned Go 6f1263af4 uses time.Parse(time.RFC3339, ...) for quoted
CloseTime bounds. Its fallback parser accepts a single-digit hour.
[Run 53039023024](https://github.com/auenkr/temporal-rs/actions/runs/53039023024)
at 5ea018b34 passed the Go oracle and numeric Rust case, then Rust
rejected the same interval expressed with T0:13:21 and offset +02:00.
The filestore parser pads that hour before normal timestamp validation.
The shared S3 parsing path is unchanged.

The fixture requires workflow/雪, type sample and Completed within
(1700000001123456789, 1700000001123456795] nanoseconds. At size two
the pages must contain run-12 and run-8, then run-6. Run-10 matches
everything except workflow ID. Other records isolate wrong type, wrong
status, the exclusive lower edge and a timestamp above the upper edge.
The Go oracle also replays Rust cursors on Rust-written records.

[Run 53039280819](https://github.com/auenkr/temporal-rs/actions/runs/53039280819)
passed at e0ca6b625 with matching records and cursor bytes for both
representations of the interval.
