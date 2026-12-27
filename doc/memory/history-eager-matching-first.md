# Matching completion before History replacement

[Actions 52187452443](https://github.com/auenkr/temporal-rs/actions/runs/52187452443)
passed `history_eager_matching_first` at `3592b41e73b9d90f2df936f96cbd485ae52fdeed`
above [inline-first recovery](history-eager-mixed-partial.md). Artifact
`18007542933` has the reports, Matching logs and `history-peers/<label>`
call traces and listener proofs. One dispatch ran only the new case once per
lane with disposable PostgreSQL databases and unchanged Go Frontend, Matching
and Worker at `6f1263af4e13f70502187053004d4680d582e043`.

| History | Source PID | Replacement PID |
| --- | ---: | ---: |
| Go → Go | 30895 | 31099 |
| Go → Rust | 31342 | 31548 |
| Rust → Go | 31751 | 31976 |
| Rust → Rust | 32178 | 32376 |

In each lane only event 6 reached Matching. Its completion linked to its
first-attempt start before the crash. With History down, the two persisted
rows matched inline tokens 5 and 7 including started clocks. The replacement
rejected token 6 with typed public NotFound before either inline completion.
History remained protobuf equal and both pending rows stayed byte-identical.
Describe showed both activities started on attempt one.

Original tokens 5 and 7 completed in order. All three final replays returned
the same exact public NotFound, giving four rejections per lane. The Go peer
wrapper recorded Unknown with the expected message. Closed history linked one
start and completion per scheduled activity and zero pending rows remained.

This verifies acknowledged Matching-first completion under controlled grants.
It leaves lost replies, concurrent writes and external side effects untested.
No production changes or reruns of the earlier selectors.
