# Priority and request IDs through direct remote option reapplication

Base `73ea6af24`. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`
service/history/workflow/util.go ShouldReapplyEvent includes options.
service/history/ndc/workflow_resetter.go allows them to reset closed runs.
Rust previously rejected this input before reaching mutable-state replay.
Direct History now validates option attributes during batch selection, then
uses existing reapply_event on running and rebuilt branches. Workflow and
update callback attachments and time-skipping changes stay guarded. The
Admin mixed-batch negative control now uses a time-skipping change.

Use manual **History direct ReapplyEvents** with `remote_options=true`.
[Paired job 162735721888](https://github.com/auenkr/temporal-rs/actions/runs/52592028740/job/162735721888)
at `df2626ab4` passed the live comparison on Rust then fresh pinned Go
History, including remote updates and original signal checks. The job
failed afterward on rustfmt import wrapping. The Rust-only mixed batch of
priority followed by unsupported time skipping returned Unimplemented
and left the row and public history unchanged. Both owners matched:

| Input | SQL row version | Pending task | Stamp | Priority | Attached option IDs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Start | 2 | 2 | 0 | unset | 0 |
| Local version | 2 | 2 | 0 | unset | 0 |
| Remote with same-batch duplicate | 3 | 2 | 1 | 2 | 1 |
| Retry | 3 | 2 | 1 | 2 | 1 |
| Fresh ID, same priority | 4 | 2 | 1 | 2 | 2 |
| Changed priority | 5 | 2 | 2 | 4 | 3 |
| Separate terminated workflow reset | 3 | 6 | 0 | 3 | 1 |

The fixture checks identity, priority, request IDs and WorkerMayIgnore in
public history, each request's persisted event ID and type, current run,
next ID, task and priority. The reset linked the old and new runs at
failure event 4, reapplied options at 5 and left base history intact.
No assertions here about worker version routing, callback delivery,
nonempty links, or replication conflict resolution.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52594160072/job/162743068088)
passed against artifact 18174814716. It checked the producer and digest,
29 direct calls, the time-skipping rejection, both update markers and
identical seven-row option sequences after removing UUIDs. It checked
unchanged eval sources and gofmt, then formatted the original Rust file
and byte-compared it against the corrected file from `91452381b`.
The temporary verifier was removed and original push filters restored.
