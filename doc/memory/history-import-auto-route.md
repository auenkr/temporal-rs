# Automatic History import recovery on owner crash

M2: apply `dab82dce707cbd89d250c2ed5552345d0f001a28` on `d79274d96` plus this note. No service change. Actions `52138804014` passed all four `history-import.yml` jobs including the existing explicit transfer and earlier import cases. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

## Supported path

`client/history/client_gen.go` hashes the namespace and workflow and runs ImportWorkflowExecution through the redirector. The default basic redirector follows typed ShardOwnershipLost with a nonempty OwnerHost, not raw Aborted or Unavailable. `common/rpc/grpc.go` Dial installs the status converter. `client/history/retryable_client_gen.go` wraps the whole operation with ThrottleRetryContext, so a transient failure starts another resolver lookup. `common/resource/fx.go` supplies `common.IsServiceClientTransientError` in production. The normal History policy caps ordinary errors at two attempts (50ms initial interval); do not infer that this default spans a process crash.

`AUTO_IMPORT` uses two independent Go history.NewClient pools with rpc.Dial and history.NewRetryableClient. Each caller issues one final import. The supported static resolver seeds only 7334 throughout, initially the non-owner. No resolver update, endpoint override after crash, manual hint following, application retry or gRPC retry. The observer validates identical input and ownership hints; only payloads sent to 7234 count for the insert gate. The retry wrapper uses the production predicate with an explicit 250ms exponential policy capped at 2s, 48 attempts and 85s, a 90s caller deadline and 96 wire invocations per caller. This tests production routing and retry code, not dynamic ring discovery in the test client. Both servers use real membership; replay goes through the live Go Frontend AdminService.

## Results

| Owner → survivor | Job | Wire calls per caller | Winner | Time to checked SQL snapshot |
| --- | --- | --- | --- | --- |
| Go → Go | 161222614928 | 13 | 0 | 9.345s |
| Go → Rust | 161222614804 | 13 | 1 | 9.010s |
| Rust → Go | 161222615036 | 11 | 0 | 7.337s |
| Rust → Rust | 161222614584 | 11 | 0 | 7.429s |

Each trace alternated 7334 Aborted (owner 7234) and 7234 Unavailable until 7334 returned one empty OK and one AlreadyExists `duplicate task, completing it`. Both owner payloads were outstanding with the target insert open, no execution/current row and four staged nodes. Owner process death left the survivor PID intact; shard 2 advanced range 1→2. Each pair had one execution and current owner, record version 2, next event ID 6, write version 1 and unchanged physical history digest. Frontend duplicate replay preserved the state/data hashes and all four raw blobs `[1 3 4 5]`. The inherited cold-nodes marker here is a read on the live survivor, not a restart. Timing includes the two-second insert gate and SQL checks; these observations are not latency guarantees.
