# Live reverse and admin raw pagination over superseded rows

[Actions run 52510346627, job 162454271022](https://github.com/auenkr/temporal-rs/actions/runs/52510346627/job/162454271022) passed on `87789ce1409fb80704a92a103f86e2ee745f49d5`. The checkout log confirms Go `6f1263af4e13f70502187053004d4680d582e043`. Go History ran first and Rust History second, each with Go Frontend, Matching and Worker. The paired workflow checked distinct service PIDs and executable paths. The final workflow is manual-only.

The completed five-event runs were `01a2c192-1eef-7938-87f3-e71a6679e97a` (Go) and `95033739-2df1-467c-a10a-3d719e0f9393` (Rust). In each isolated PostgreSQL 17.5 database, the fixture saved the original three batches and inserted four older versions with a changed first event task ID. SQL stores negated transaction IDs. In ascending node and stored transaction order, both layouts before and after pagination were 1 visible, 1 stale, 1 stale, 3 visible, 3 stale, 4 visible, 4 stale.

| Requested size | Reverse event counts | Raw V1 and V2 node IDs per call |
| --- | --- | --- |
| 1 | 2, 1, 2 | [1], [], [], [3], [], [4], [], [] |
| 2 | 2, 3 | [1], [3], [4], [] |

Both arms returned events 5 through 1 with exact protobuf equality against their own SQL originals. Reverse counts events and keeps batches intact. Raw V1 (inclusive 1–5) and V2 (exclusive 0–6) exposed one storage read per call. Every nonterminal page, including empty ones, had an advancing cursor with matching identity and a persistence token. Only the final empty page exhausted the cursor. At size 1, the seventh physical row filled the read, so the eighth call was needed to establish exhaustion. All visible raw bytes matched SQL.

This covers direct History RPCs on single-branch closed workflows. Superseded rows were deliberately inserted on the disposable runner. There was no crash, concurrent append, cross-server token handoff, branch refresh or public Frontend pagination in this run. No production change was needed.
