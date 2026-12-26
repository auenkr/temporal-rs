# Nine Frontend RPCs with no success path in pinned Go

Go submodule `6f1263af4e13f70502187053004d4680d582e043` on base `84dbfc04f`. The existing `frontend_config` selector now compares raw gRPC status protos to pinned `serviceerror` values before comparing stable reports and traces between implementations. This checks every detail payload and rejects extra details. The public listener is `127.0.0.1:7233`. History, Matching and Worker remain Go on separate fresh PostgreSQL fixtures.

## Handler classification

- `go/service/frontend/workflow_handler.go` lines 4130–4158 unconditionally reject DescribeDeployment, GetCurrentDeployment, GetDeploymentReachability, SetCurrentDeployment and ListDeployments with Unimplemented and `Deployments are deprecated and no longer supported, use Worker Deployments instead`.
- Lines 8124–8152 return Unimplemented with `FetchWorkerConfig command is not enabled.` under either setting. UpdateWorkerConfig with a supplied config returns Unimplemented with `UpdateWorkerConfig command is not enabled.`. An absent config yields InvalidArgument `WorkerConfig is not set` by default and when explicitly enabled. With commands disabled, the gate returns Unimplemented first. The default is true in `go/common/dynamicconfig/constants.go` at line 4226. A nil top-level Go request cannot be sent over gRPC.
- `go/service/frontend/workflow_handler.go` lines 8175–8176 return Unimplemented `method TriggerWorkflowRule not supported` without reading the request or configuration. The rule API gate defaults to false. This matrix checks the full status with the gate enabled, disabled and at default, plus namespace precedence. M11 run `52003928486` documented in `bff69cf75` separately demonstrates successful enabled rule CRUD.
- `go/service/frontend/admin_handler.go` line 1818 always returns Unimplemented `ResendReplicationTasks is not implemented in AdminHandler`. Both empty and populated requests exercise this on the public port. The separate admin repair fixture retains its existing check.

## Validation order and counts

The eight Workflow methods use nine calls per namespace, including both UpdateWorkerConfig shapes. The fixture uses the ordinary namespace, explicitly enabled and disabled namespaces, an empty name and an unknown name. Go baseline `52004815869` established that the earlier registry lookup returns InvalidArgument `Namespace is empty.` before the later validator can return `Namespace not set on request.`. An unknown name returns NotFound with one NamespaceNotFoundFailure containing the requested name. All other cases require zero details.

Across 47 calls per side the expected totals are 27 Unimplemented, 11 InvalidArgument and 9 NotFound. Namespace rejection can place a method in the inventory's error-only category even when its handler always returns Unimplemented. Preserve the independent OK gate and the existing strict inventory checks. None of these nine methods has a successful operation in this Go revision.

## Verified pair

Actions `Frontend configuration parity` run `52006668307`, job `160799139481`, passed at `bb83aeccfc39e4519497a9b31d16c53839e9fef8` on `wip/m3-go-limited`. Both `frontend_config` sides passed full status assertions, sorted `limited.tsv` equality, listener proofs, existing successful method checks, report comparison and formatting. The default namespace is generated independently per side. Report it as `default` while retaining the actual namespace on the wire. Run `52005659902` exposed this difference in labels.
