# Reverse History on MySQL and missing branch validation

At d93f959bb the reverse reset and deletion probes only ran on PostgreSQL.
Use the MySQL input of History reverse pagination for an isolated MySQL 8.4
service on loopback port 33306. PostgreSQL remains the default. Setup uses
the pinned Go v8 schemas and separate temporal_baseline and
temporal_rust_history databases with matching visibility databases.

The retained-prefix query uses UUID_TO_BIN without byte swapping. Check
zero original executions, one surviving tree entry and ordered node starts
{1,3,4}. The two old cursors cover the removed suffix and surviving prefix.
Neither can resolve the deleted execution. The fork cursor must still
traverse and replay the original nodes after either owner change.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 checks explicit run
mismatch in service/history/api/getworkflowexecutionhistoryreverse/api.go.
With default validation, ValidateBranchTokenForExecution in
service/history/api/token.go then rejects an empty branch before loading
mutable state. Rust previously called located first, so a deleted run
masked the missing branch with NotFound. Snapshot the validation setting
once and check for an empty branch before acquiring the workflow lease.
The regression clears only the branch on a saved original cursor. Expect
InvalidArgument for the missing branch, the distinct run mismatch message
with a conflicting reset ID, and NotFound for the unmodified original.

[MySQL run 53037939612](https://github.com/auenkr/temporal-rs/actions/runs/53037939612)
at 5c2d1e0f8 passed both Go controls and both mixed handovers. All four
fixtures logged port=33306 rows=0 1 {1,3,4} and successful replay. This
run preceded the missing-branch fix.

[PostgreSQL run 53038138923](https://github.com/auenkr/temporal-rs/actions/runs/53038138923)
at be6a2929d passed the same handovers plus the missing-branch regression
and formatting checks. The validation change runs before persistence access.

[Post-fix MySQL run 53038928881](https://github.com/auenkr/temporal-rs/actions/runs/53038928881)
at 4b39a8d95 used the runtime and evals from 7eadc9443. Both Go controls
and Rust → Go and Go → Rust passed. Missing branches with omitted or
matching run IDs returned InvalidArgument with “Invalid NextPageToken.”
A conflicting reset ID took precedence. Both unmodified old cursors and
the fresh old lookup returned NotFound. The survivor traversed [3] then
[2,1] and replayed [3,2,1] after deletion. The temporary push trigger
was removed, leaving MySQL opt-in.
