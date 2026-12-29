# Manual canary archive coverage and recovery

The [manual runbook](sdk-canary-runbook.md) and [case audit](cadence-canary-coverage.md)
cover steady-state archive reads. The suite owner confirmed archive code
through `ab29548f9` on candidate `caf31a3a8`. Later experiments below are
separate evidence. They do not change the candidate's workflow count.

## Public SDK evidence in the candidate

Select one mode in **Public SDK history and visibility archival**. These
local filestore checks pair Go and Rust Frontend and History with Go
Matching and Worker.

| Input | Verified behavior |
| --- | --- |
| Defaults | [52512839799](sdk-archive-canary.md) checked eight archived histories and filtered visibility after primary deletion. |
| `replace_frontend` | [52518267516](sdk-archive-frontend-swap.md) compared both readers on the same retained files. |
| `transfer_cursor` | [52522585903](sdk-archive-cursor.md) resumed archived visibility page one through the empty terminal page. |
| `transfer_history` | [52524597535](sdk-archive-history-token.md) resumed archived events with the saved Frontend token. |

## Supplemental evidence outside that candidate

* [Before publication][pre], run 52528105273 passed. Replacement History
  published pending archives in both directions with either Frontend.
* [After publication][post], **52530634539 failed strict byte equality**
  in all four arms before mutation checks. Retained diagnostic 52533113184
  found the same filenames and parsed JSON across all 16 files. All hashes
  changed after the outage. Eight histories matched live events, visibility
  was complete and final SQL counts were zero. Keep the original failure
  visible even though Go does not guarantee canonical JSON output.
* [Controlled writes][overwrite], 52534253659 verified both readers saw
  missing History and successful empty visibility during Go removal and
  internal errors after empty file creation. Both Rust replacement pauses
  returned complete records.
* [Saved visibility cursors][cursor], 52535905124 verified all four reader
  handoffs. Resuming before the restored ID yielded 10/10. Resuming past
  it yielded 9/10 without error. Both fresh scans recovered all ten.

When completeness matters, wait for publication to settle, restart from
page one and reconcile ordered IDs and counts against the expected ledger.
Retrying only errors misses silent omissions. The forced pauses establish
possible outcomes on local storage. They do not measure production rates,
remote providers or uninterrupted availability. The strict producer and
the characterization probes have different pass criteria.

[pre]: https://github.com/auenkr/temporal-rs/blob/8a739ff66a12aebe8c1d5f85094016af364d598b/doc/memory/sdk-history-prearchive.md
[post]: https://github.com/auenkr/temporal-rs/blob/8a739ff66a12aebe8c1d5f85094016af364d598b/doc/memory/sdk-history-postarchive.md
[overwrite]: https://github.com/auenkr/temporal-rs/blob/8a739ff66a12aebe8c1d5f85094016af364d598b/doc/memory/filestore-overwrite.md
[cursor]: https://github.com/auenkr/temporal-rs/blob/8a739ff66a12aebe8c1d5f85094016af364d598b/doc/memory/filestore-cursor.md

## A successful history traversal can stay on an older version

[Job 162544488190](https://github.com/auenkr/temporal-rs/actions/runs/52536931757/job/162544488190)
at `70db646e7dc03304ccbe711a9addfffc34e094fa` passed the previous boundary
and visibility checks and the [version probe](https://github.com/auenkr/temporal-rs/blob/70db646e7dc03304ccbe711a9addfffc34e094fa/evals/filestore-overwrite/version.py).
[Seven-day artifact 18150757457](https://github.com/auenkr/temporal-rs/actions/runs/52536931757/artifacts/18150757457)
has SHA-256 `fbdf917bbb2bc23f40167b4ae9a4595d3d2f7d47af976f3a03df589f8b6c3ff9`.

The [Go Frontend](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler.go#L7148-L7154)
and [Rust Frontend](../../rust/crates/temporal-frontend/src/workflow_handler/histories/archived.rs#L65-L74)
leave the first archive version unspecified. The filestore readers choose
the highest present version, then carry it and the batch index in the
token. The earlier single-version test explicitly pinned version 10.

This runner seeded two synthetic three-batch histories for the same IDs
at versions 9 and 10. Each page held one event. Before removal both
readers selected 10. While Go held version 10 absent, both unversioned
reads succeeded on 9. Explicit 10 and the earlier version 10 cursor both
returned NotFound. After byte-identical restoration, Go→Go, Go→Rust,
Rust→Go and Rust→Rust each returned event IDs 1, 2, 3 entirely on 9 for
the gap cursor and entirely on 10 for the baseline cursor. No mixed
versions occurred. Fresh latest and explicit 10 returned all three events
on 10 in both readers.

For latest-history validation restart without the saved cursor after
publication settles and compare against the expected history. Event IDs
alone cannot distinguish these versions. Explicit version selection here
is a filestore control. No public service was started and this fixture
does not establish how often multiple versions coexist in production.
