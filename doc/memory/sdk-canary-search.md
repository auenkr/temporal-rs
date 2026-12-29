# Typed search attribute canary

On 2026-12-29 [Actions 52512927891](https://github.com/auenkr/temporal-rs/actions/runs/52512927891/job/162462939972)
passed at `f1bac62321cfdffdc4c13fc10fff8dfe925f4860`.
Each arm passed four upserts, 22 events and six list/count pairs.
The stopped databases confirmed both final values in all four runs.
Go assigned Keyword07 and Int02, Rust assigned Keyword01 and Int01.
Physical slots can differ across namespaces, so use each namespace's
persisted map to reconcile its public aliases.
[Artifact 18142325748](https://github.com/auenkr/temporal-rs/actions/runs/52512927891/artifacts/18142325748)
has seven-day retention. The branch-only verification trigger was removed
after this run. The test steps are unchanged.

The [manual workflow](../../.github/workflows/temporal-sdk-search-attributes.yml)
runs one public Go SDK v1.51.0 executable against four pinned Go roles
(`6f1263af4e13f70502187053004d4680d582e043`) and then four Rust roles.
Each arm has a fresh namespace and separate disposable PostgreSQL 17.5
databases. The launcher checks executable paths and role commands. The
checker binds the same process IDs to the namespace before and after.

The [Cadence probe](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/searchAttributes.go)
upserts a keyword, waits two seconds and invokes an activity to list
workflows and fetch history. Here the [SDK client](../../evals/cmd/sdk-canary/search.go)
registers keyword and integer aliases through OperatorService. Two workflows
upsert red/1 and blue/2 and wait for a signal. Each exact filter must return
one matching workflow and run, both decoded values and the expected status.
Count must agree. Red/2 must be empty. After the signals, done-red/11 and
done-blue/12 must be visible as completed, with no old label or low score
remaining. Positive visibility observations can converge for up to 40 seconds
each. A failed open observation remains a failure even if closed reads succeed.

The [public checker](../../evals/scripts/check-sdk-search.py) requires 11
events per run, upsert links to workflow task completions 4 and 9, exact
typed values and final results. The [read-only SQL checker](../../evals/cmd/check-canary-sql/search.go)
restores physical field names using the persisted namespace mapping before
comparing complete event protobufs with history nodes. It also checks the
execution, current pointer, closed visibility and both final indexed values.

Scope excludes Elasticsearch, Cadence's time-window predicate, its activity
and timer path, mixed-role replacement and a visibility latency guarantee.
