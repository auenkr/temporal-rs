# Abrupt History loss during open pagination behind Rust Frontend

On `a935bc13f` take `940a906da` and the manual-only cleanup together.
[Actions 52480614753](https://github.com/auenkr/temporal-rs/actions/runs/52480614753/job/162353974426)
passed on `940a906da447f5039aaee5c4454b5c972dad5ec0` with a temporary
branch trigger. [Artifact 18127128435](https://github.com/auenkr/temporal-rs/actions/runs/52480614753/artifacts/18127128435)
has digest `sha256:9f1fd29837013de29bf654a383171f3d5b0599e4f844e6f3f117c3f11fb35162`.
For retained public checks set CANARY_OPEN_CURSOR, CANARY_SWAP_HISTORY
and CANARY_CURSOR_CRASH to true.

The same official Go SDK v1.51.0 application exercised pinned Go
`6f1263af4e13f70502187053004d4680d582e043` first. On a fresh PostgreSQL
pair the crash arm kept Rust Frontend PID 23665 and Go Matching and
Worker unchanged. The open predecessor was
`01a2c0ea-184d-77cc-bdaf-243a9654d335`.

| Cursor after page | Killed History | Replacement | Recovered events | First resumed ID |
| --- | --- | --- | ---: | ---: |
| 2 | Go 23664 | Rust 24509 | 332 | 57 |
| 5 | Rust 24509 | Go 24608 | 336 | 142 |

Each kill followed the append signal and a settled SDK history ending
in WorkflowTaskCompleted. The launcher verified SIGKILL via the child
wait status before recovery. The death record, resumed barrier, previous
response and next request agreed on the opaque token for each handoff.
The SDK independently reread every recovered event before resuming.
Both reads matched their respective pre-kill snapshots exactly.

Both arms grew from 328 to 332 to 336 events. All 12 page lengths at
requested size 17 matched Go. The last page contained IDs 312–336 and
included all eight appended events once each. Only after exhaustion did
the client signal finish. The predecessor closed at 361 events and
continued to `eadf8588-ce47-40b5-827c-71b9350ef6fb`. Cross-arm checks
matched event positions, types, references, signals and inputs, timer
and activity IDs and attempts. Within each arm read-only PostgreSQL
checks matched all SDK events, totaling 18 histories, 18 executions,
12 current rows and 18 visibility rows. The job passed 62 public and
30 SQL rejection controls.

These are settled writes. The test does not kill during commit, lose a
write reply or overlap failures. Go History served the last page through
Rust Frontend. The Go control ran without a crash. Other modes were not rerun.
