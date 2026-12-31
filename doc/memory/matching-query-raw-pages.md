# Paginated raw query replay across namespace aliases

[Focused Evals 52966581579](https://github.com/auenkr/temporal-rs/actions/runs/52966581579) passed at a52ed61a3 with Go 6f1263af4e13f70502187053004d4680d582e043. Select matching_query, matching_query_pages=true, one iteration and auto services. The flag enables internal raw history and matching.historyMaxPageSize=3. The existing [single-page probe](matching-query-raw-alias.md) remains available independently.

SQL assigns free keyword slots in arbitrary order. Each arm fills ten slots in each of two fresh namespaces, reads the namespace mapping and starts a workflow using the alias for Keyword01. Direct History reads confirm the same physical column. Go observed BlueQuery7 and GreenQuery8. Rust Matching observed BlueQuery4 and GreenQuery6. The alias suffix is incidental.

The first workflow task upserts the value with suffix -first. A signal schedules a second task which upserts -second and establishes sticky execution. Both sticky success and rejection still require empty history. Fallback and normal queries each returned the first five events on the poll, including the start and first upsert. Matching supplies this page and the continuation token. The worker follows that token through public GetWorkflowExecutionHistory with page size one until exhaustion.

All eight replays across both implementations returned five pages and consecutive event IDs 1–10. The start and upserts at 5 and 10 each had only the expected alias, type Keyword and exact run-specific value. No physical name or other namespace alias leaked. Duplicate query completion rejection remained intact.

No additional runtime gap surfaced. Only Matching varied. Go Frontend and History served continuation pages on PostgreSQL. The probe covers sequential namespaces, without concurrent alias reassignment.

## Rust continuation services

[Focused Evals 52968930530](https://github.com/auenkr/temporal-rs/actions/runs/52968930530) passed at c3f57b5a3 against the same Go pin. Artifact evals 18331288646 contains the reports. Select matching_query with matching_query_pages=true, one iteration, frontend=rust, history=rust, matching=rust and worker=go. This explicit combination runs three isolated candidates against one Go baseline. Auto selection retains the original Matching-only comparison. The existing lane checks verify the registered services, distinct binaries, PIDs and executable paths.

| Frontend | History | Matching | Replays | Observed events per page |
| --- | --- | --- | ---: | --- |
| Go | Go | Go | 4 | 5, 2, 1, 2, 0 |
| Rust | Go | Rust | 4 | 5, 2, 1, 2, 0 |
| Go | Rust | Rust | 4 | 5, 2, 1, 2, 0 |
| Rust | Rust | Rust | 4 | 5, 2, 1, 2, 0 |

Every arm read Keyword01 directly from History in two namespaces and required different Blue and Green aliases on the worker side. Both fallback and normal query replays preserved the typed start value and both updates, with consecutive IDs 1–10. The second upsert arrived through public History pagination. The final empty response exhausted the token. Page sizes are observations, while event continuity, values, types, isolation and bounded exhaustion are assertions. No production change was required.
