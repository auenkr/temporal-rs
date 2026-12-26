# Production Frontend HTTP comparison

From `e4a77e11c`, Actions Evals **51993861417** passed two iterations on
`bbbccc79903ba64462ecb6117d3292718adbeb44`, branch `wip/m11-frontend-gateway`.
Use `scenario=frontend_gateway`, `frontend=rust`, `history=go`, `matching=go`,
`worker=go`, `iterations=2`, `log_level=info`. This compares the pinned Go
server with only the production Frontend replaced in a second disposable
PostgreSQL cluster. Every Frontend restart checks its executable. HTTP evidence
is separate from the gRPC trace. No Nexus fixture or proxy is used.

The Go control in 51992170184 established the response contracts but failed
its first quota admission. Stopping the system Worker alone does not stop
the SDK application pollers started by SetupNamespace. Use temporal-system
directly, skip SDK setup and stop the system Worker before replacing Frontend.
The remaining Go peers stay running. The passing comparison checks:

- `evals/config/frontend-gateway.yaml`: exact loopback and wildcard host
  admission; denied host returns 403/code 7 with text/plain; charset=utf-8
  even with pretty requested. Default gateway content type is literally `*`
  for ordinary success and errors. Pretty requests retain their JSON type.
- Unknown paths produce 404/code 5; PUT on the GET system-info binding gives
  501/code 12, Method Not Allowed. Duplicate scalar pageSize query values
  produce 400/code 3 and identify page_size rather than accepting the last.
- With both TEMPORAL_AUTH_AUTHORIZER and TEMPORAL_AUTH_CLAIM_MAPPER set to
  default, anonymous and malformed bearer namespace requests return 403/code 7,
  while system-info remains public. Compare status, content type, code,
  message and namespace name with the Go record in `gateway-go.json`.
- Before and after enabling authorization, compare the full pinned swagger
  JSON (987730 bytes) and OpenAPI YAML (884673 bytes), queries, prefix paths
  and six alternate methods. `evals/config/frontend-quota.yaml` sets host
  RPS to one; alternating documents gave 200, 200, empty 429, empty 429,
  then 200 after refill on each implementation.

The run also checked gateway Rust formatting and the new Go probe formatting.
It does not establish signed JWT role mapping, namespace-specific quotas,
all gateway routes, or all response fields. The host guard was not relaxed.

## Signed role controls across HTTP and gRPC

Branch `wip/m11-frontend-roles` preserves the gateway branch and includes M5
trace base `599b071fb`. Actions **51995734130** passed on
`9eb841731a146fc9e42298e74c91d1e263565e60` using `frontend-trace.yml`,
`scenario=frontend_roles`, `strict=false`. The report-only inventory setting
does not relax the scenario assertions. Each side uses a separate PostgreSQL
database and swaps only Frontend. Stop the system Worker before enabling
authorization, keep History and Matching in Go, and use the default mapper
and authorizer with a fresh temporary public JWKS per side. Private keys and
five-minute bearer tokens stay in the evals process, outside reports.

Each side ran 27 decisions on port 7233 and the same 27 via HTTP on 7243:
10 allowed and 17 denied per transport. Namespace A readers can describe,
writers can also start workflows, and admins can also update the namespace.
All three roles were denied every operation in B. A B reader had the reverse
read boundary. System admin registered both namespaces, exercised all three
operations in B and terminated every successful start by its returned run ID.
Check the returned namespace name and updated description, and require
PermissionDenied or HTTP 403/code 7 with `Request unauthorized.` on denials.

Artifact `frontend-trace` 17930448150 includes listener proofs and client
traces. Six WorkflowService methods had paired OK statuses, including setup
and cleanup. HTTP decisions are in the job log, not the gRPC inventory.
The missing-method and wrong-window controls passed. No additional production
gap was demonstrated. This does not cover JWKS rotation, custom claims,
other services' role requirements, or audit of denied operations' storage.

## Public WorkflowService namespace lifecycle

Actions **51997934609** passed `frontend-trace.yml`, `scenario=frontend_lifecycle`,
`strict=false`, on `5ba1dcf4111f755ffb986724c1a87120866aea69` from
`wip/m11-frontend-lifecycle`. Same isolated signed fixture, gRPC only. Use
one iteration per fresh database because names are fixed for status comparison.
Artifact 17931073715 contains listener proofs, paired calls, and Go reference
protos in JSON. All five focused methods had paired OK completions; the
inventory's negative controls removed DeprecateNamespace and changed windows.

- Namespace admin registered, updated and deprecated its own namespace;
  reader described it. A system admin looked it up by UUID, registered two
  more names and listed all four including temporal-system. Page sizes 1 and
  2 reproduced the default list exactly before and after deprecation, with
  no duplicates or omissions. Tokens and UUID ordering are local to each DB.
- Compare registered, updated and deprecated protobuf messages across sides
  after checking and clearing only the generated ID. The update changes
  retention from 24 to 48 hours and merges data while preserving owner email.
- All nine error status protos matched, including typed namespace duplicate
  and missing details, four authorization denials, missing retention and
  simultaneous name/ID with strong and weak consistency. The two identifier
  errors differ in whitespace in Go; keep both literal messages.

No production change was needed. No Operator deletion, archival, replication,
cross-database page token handoff or weak-cache freshness assertions here.
