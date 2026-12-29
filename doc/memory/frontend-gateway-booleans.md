# Public Frontend HTTP boolean parameters

The public HTTP gateway in the release audit has a separate conversion step
before protobuf decoding. At cb796a2ab the Rust parameter binder used Rust's
boolean parser, which accepts only lowercase true and false. The pinned Go
gateway uses strconv.ParseBool. The Rust binder now uses the existing
temporal_common::go::strconv helpers for parsing and quoting errors.
Duplicate scalar rejection still precedes conversion. JSON body decoding,
routing, authentication, host checks and quotas are unchanged.

## Reproduction

Use the paired `frontend_gateway` scenario in disposable Actions with Go
History, Matching and Worker. The scenario stops Worker before the HTTP
probes. Run Go first and keep its gateway-go.json for the Rust comparison.
The pinned server is 6f1263af4e13f70502187053004d4680d582e043.

* Legacy DescribeTaskQueue includes taskQueueStatus only when requested.
  Check presence for 1, t, T, true, TRUE and True and absence for 0, f, F,
  false, FALSE and False. Alternate both HTTP route prefixes and both
  includeTaskQueueStatus and include_task_queue_status.
* DescribeNamespace must reject yes, TrUe, the empty value, a leading
  space before true, a newline after 0 and a quoted false. Compare HTTP
  400, gRPC code 3 and the complete Go error including the proto field
  name weak_consistency and escaped input. Also reject duplicate values.
* ListNamespaces exercises nested namespaceFilter.includeDeleted=1.
  This checks admission only. No deleted namespace is seeded.

The comparison covers scalar GET query parameters. It does not establish
boolean list, map, path, DELETE or JSON body coverage.

## Evidence

[Actions 52612046285](https://github.com/auenkr/temporal-rs/actions/runs/52612046285)
at abaaa8569 passed with separate PostgreSQL databases and the same client
for all three arms. [Artifact 18183966416](https://github.com/auenkr/temporal-rs/actions/runs/52612046285/artifacts/18183966416)
contains the traces, reports and Go snapshot. The original Rust arm restored
only http_api.rs from cb796a2ab and failed as required on the first alias,
includeTaskQueueStatus=1, with HTTP 400, code 3, "invalid boolean".
It stopped there. Go and fixed Rust returned HTTP 200 with status present
for 1 and absent for 0. Both passed all 20 new checks, the existing gateway
controls and the paired comparison. Go and Rust formatting checks passed.
Code and eval are in 630c49327. The temporary workflow was removed after
dispatch. Use the existing scenario for ongoing comparisons.
