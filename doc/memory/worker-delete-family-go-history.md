# Guarded deletion workflows with disposable Go History

Branch `wip/m7-delete-family-go-history` starts at `034bc05ab`. Pick `7879d8040c2ddeacce7756a77a3a29038b8c9242` then `fd5ba3c9193b0720408bd7e1d0ab00efe0e7bb11`. [Initial Actions job](https://github.com/auenkr/temporal-rs/actions/runs/52303104134/job/161754600764) and [final verification](https://github.com/auenkr/temporal-rs/actions/runs/52305141923/job/161761510928) passed. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`.

The dedicated Actions job starts Go Matching, History and Frontend on loopback with fresh PostgreSQL databases. It omits the Go Worker service. The Go driver creates only the disposable eval namespace and submits two parent workflow starts. The Rust test checks the freshly returned namespace ID and random description before polling. It requires the nondefault delete-namespace-eval feature, explicit ignored-test selection and mock providers. All local activities, page deletion and visibility checks use synthetic responses. There is no real deletion API call or namespace cleanup. The target fixture and fixture-deleted-abcde are strings in workflow payloads. Neither is a registered namespace.

The runner reads server histories through the Go SDK. No child or activity events are synthesized for this job. Final observed runs were:

| Workflow | Run ID | Events | Result |
| --- | --- | ---: | --- |
| Rejected selector | 01a2bcda-a657-78c5-b21d-c36d919a5b2c | 5 | InvalidArgument before markers, activities or children |
| Parent | 01a2bcda-a6a9-7016-a65a-8afa5ca1f8f8 | 18 | Completed after reclamation started with ABANDON |
| Reclamation | 01a2bcda-a6c2-7451-81b9-33ccfe751cc3 | 32 | Waited for execution child and mock visibility check |
| Execution child | 01a2bcda-ba71-79cb-86af-0c53446bbda8 | 12 | Four synthetic successes and one synthetic error |

Both child starts linked back to the initiating parent run and event. The child input protobufs matched the parent initiation payloads. Each remote mock activity completed on attempt one. The page completion and execution child result carried the same counts and the visibility check received one error. No workflow task failed or timed out. The mock local call order matched and the disposable eval namespace retained its original ID and Registered state after worker shutdown.

This verifies one mixed-result page with successful visibility and a rejected selector. It does not cover blocked visibility, retry or takeover on real History. NamespaceDeleted is a mock result. The existing scripted tests remain available separately. No shared worker wiring, default startup or production provider changed.
