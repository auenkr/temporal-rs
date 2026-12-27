# Close-event-only handoff

`history_close` runs both Rust → Go and Go → Rust with the same Go peers, plus an all-Go control. It saves a timed-out close-only cursor on a waiting workflow, replaces History, and sends the opaque cursor to the new process without an explicit run ID. A gRPC outbound-payload notification and another 500 ms with no reply precede the finish signal. The poll must wake within five seconds, ahead of the eight-second RPC's buffered timeout, return only the exact completion event from the full frontend history, and return no cursor. This establishes client-visible overlap, not direct instrumentation of server notifier registration.

Pinned Go `service/history/api/getworkflowexecutionhistory/api.go` explicitly drops the close-event continuation. Rust SQL `src/sql/history.rs` emits a storage cursor for a completely filled page, including a single final node at page size one. Do not expose that cursor after selecting the closing event. This test intentionally requests one node. The separate forward scenario exercises ordinary pagination and must retain its storage cursor.

Run `history-close.yml` on disposable Actions PostgreSQL. This is not a claim of passing CI or coverage of failure, cancellation or continue-as-new.
