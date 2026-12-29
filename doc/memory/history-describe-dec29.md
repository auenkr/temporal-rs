# Four unmatched History Describe observations

The tested revision was 7dd31d2951043e7793bda996d8aecbf97c2b25fb with
Go 6f1263af4e13f70502187053004d4680d582e043. Retained-only audit
[52453995936](https://github.com/auenkr/temporal-rs/actions/runs/52453995936)
at f738fb140, job 162266660241, artifact 18115794227 verified both input
archive digests. It joined each literal Frontend queue_executors message
from PEERS 52448770251 artifact 18115517174 to saved union 52453198995
artifact 18116497766. Each side had two successful Delete calls and two
Unknown Describe observations on the History listener.

| Owner | Workflow ID | Run ID | Retained log evidence |
| --- | --- | --- | --- |
| Go | 38067496-fb5a-4c8b-8f83-16994e4ae5e2 | 01a2c025-328f-7e58-948d-ef1e24d71d2d | Delete, baseline-logs/02-history-go.log line 204 |
| Go | e2898d84-63f7-4588-b702-7e8ee11831f5 | 01a2c025-3290-767f-b376-9f2f6e8f254d | Delete, same log line 203 |
| Rust | 400e58b8-ab77-42b9-b4e8-a258436096be | 83ff0237-22a5-4f82-8b43-6143b8042a23 | No ID hit |
| Rust | bf3bedb0-17ff-423d-8b36-1f0dbddf74dc | c4b4b4b6-8d7e-4a87-9e7b-21ed1196c1d5 | No ID hit |

The original records contain caller, code, message, method, peer and
scenario. They lack request fields, wire details and per-run state labels.
The two deletion cases run concurrently. The passing scenario requires
typed NotFound and zero visibility rows after both deletes. That aggregate
check cannot assign the original running and closed labels to specific IDs.
The Go log matches bind both IDs to deletes. The Rust archive lacks that
independent binding. Preserve all four unmatched rows and strict totals.

As in [the prior audit](history-peers-missing-workflows.md), the Go
peer wrapper observes the result after go/common/rpc/grpc.go converts
the status through serviceerrors.FromStatus. Go persistence formats the
IDs with %q and Rust uses debug quoting in manager/execution.rs. These
ordinary UUIDs do not test general escaping.

The focused probe on 1eba492a9 reuses the earlier grpc.OnFinish and SDK
capture from bcdc4f25d. It uses fresh PostgreSQL databases for each owner.
The four literal pairs are absent targets, not restored workflow histories.
Separate new workflows are described before deletion to identify running
and completed controls. The strict all trace and service sources are unchanged.

[Actions 52454319524](https://github.com/auenkr/temporal-rs/actions/runs/52454319524)
passed at 1eba492a93241dcb3a625efa609a490a7453246f, job 162267707393,
artifact 18118430678. All six Go and six Rust cases passed. Each owner
served the same four literal pairs, one fresh completed deletion and one
fresh running deletion. Each successful check required zero execution
and current-pointer rows and zero visibility records.

For each target, grpc.OnFinish returned code 5 (NotFound) with exactly
one type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure
and an empty payload. The converted History client error had Go type
*serviceerror.NotFound. The wrapper's status.Code reported Unknown while
serviceerror.ToStatus recovered code 5 and the same detail. The SDK
received the typed NotFound and the identical message and detail. The
expected message was checked for each literal pair, including quotes:

    workflow execution not found for workflow ID "<workflow>" and run ID "<run>"

The observed mapping agrees with prior focused run 52192242689. There
was no demonstrated service divergence. The replay establishes behavior
for those IDs in absent state and the labeled controls establish both
deletion paths. Neither retroactively supplies wire data or pre-delete
state for the original calls. Keep the saved union unchanged.
