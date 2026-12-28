# Execution deletion orchestration with mock activities

After b0d7e6258 take e2d45888a, fb0bdc120 and 25a98cce9 together on wip/m6-delete-executions. The implementation is delete_namespace::executions::run. It reuses the flattened reclamation input and the parent's activity retry policy. The same serializer strips NamespaceDeleteDelay for the initial child and continuation. No production registration or deletion activity implementation was added.

Actions 52252724576, job 161587534272, artifact 18033600942 (executions-mock) passed at 25a98cce90c237d29df143ab2ba87e94f76785e1. The Go SDK ran pinned server 6f1263af4e13f70502187053004d4680d582e043 workflow code against a loopback mock WorkflowService. The only registered activity was a synthetic local cursor provider. The fixture supplied page outcomes as events and replayed each closed history in Go. Rust replayed the same six histories without activities, then processed every task from full history with a fresh runtime and a mocked local cursor. The artifact contains .task inputs, .go responses and .pb histories. The Rust fixture tests require EXECUTIONS_DIR and --ignored as configured in delete-executions.yml.

| Case | Tasks | Commands | Evidence |
| --- | ---: | ---: | --- |
| single | 2 | 3 | Terminal page and success/error totals |
| parallel | 4 | 7 | Two in flight, newest completes first, replacement scheduled, drain before close |
| continue_run | 3 | 5 | Two-page cap, cursor, first-run timestamp, config and cumulative counts |
| resumed | 3 | 5 | Nonzero prior counts, binary token, stats query and final totals |
| failed | 2 | 3 | Non-retryable mocked activity failure and cause |
| invalid | 1 | 1 | Missing namespace ID, no activities |

All 24 ordered commands across 15 tasks matched. Activity and continuation inputs and completion outputs are compared as decoded JSON. Activity and continuation attributes are compared after removing those inputs. Local markers compare name, result and data except per-run ReplayTime. Failures compare message, failure info and cause. Stats use the workflow replay clock supplied directly to a timed query callback because the environment lock is held during queries. Existing handler signatures remain available. All 41 temporal-workflow library tests, focused Clippy and runner formatting passed.

Run 52250882129 exposed a pre-dispatch eager flag difference for the dedicated activity queue. The workflow now disables eager requests explicitly. Run 52251821952 exposed an extra deletion page on replay because the terminal Go binary/plain marker has zero bytes. Decode it as end of pagination. Nonempty token bytes become standard base64 inside JSON. Go also sends an explicit empty continuation header and a binary/null detail for InvalidArgument. The empty header is a shared temporal-workflow change.

The continuation and resumed inputs are separate fixtures. No live worker was registered, no service storage was accessed, and no actual deletion occurred. Live activity retries, cancellation, and a server-managed continuation chain remain outside this comparison.

## Connected mock continuations

Branch `wip/m6-delete-exec-chain` extends `5612d68e7` through `da50a04580f1bbdaab974bba27b74746fdb5fe71` with evaluation changes only. Actions 52255590957, job 161596800338, artifact `executions-mock` 18032479394 passed the six original cases, both connected cold replays, the four producer/consumer combinations, 41 workflow library tests, Clippy and formatting. Earlier run 52255192931 stopped at a rustfmt line wrap before the chain comparison.

Read the actual continuation from `continue_run-2.go` or `continue_run-2.rust` and use its input directly in the mock successor start. Each source carried cursor 0200ff, 16 successes, 2 errors, continuation count 1 and the first workflow task's timestamp. Each Rust successor task checked the exact start event and execution identity. Go→Go, Go→Rust, Rust→Go and Rust→Rust each scheduled exactly null, 0100ff, 0200ff and 0300ff in order across both runs and completed once with 32 successes and 4 errors. The progress query also matched pinned Go.

This proves page scheduling across the synthetic run boundary. The mock supplies the new run ID and activity results. No live registration, deletion or service-managed transition was exercised. Exactly-once external effects under retries remain untested.
