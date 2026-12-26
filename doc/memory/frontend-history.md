# Frontend history and visibility comparison

Use `frontend-trace.yml` with `scenario=frontend_history`, `strict=false` for this focused run. Strict mode additionally requires the entire public API inventory. The focused workflow requires an OK and an InvalidArgument trace for each of five methods on both servers. Only Frontend is swapped. The peers are pinned Go and the PostgreSQL databases are independent.

The fixture waits for one running execution in ListOpenWorkflowExecutions and ScanWorkflowExecutions and none in ListClosedWorkflowExecutions. It fails the actual polled workflow task with RespondWorkflowTaskFailed and completes its retry. The same run must move to the closed list, disappear from the open list and scan as completed. Compare method/status sets because indexing can require different numbers of successful polls.

GetWorkflowExecutionHistoryReverse requests page size one. History may return batches, so consume continuation tokens and compare every full event in reverse against that server's forward history. Require multiple pages and exactly one workflow task failure with the submitted cause and identity. Across servers compare page numbers, event IDs and types, statuses and validation error text. The fixture does not compare independently generated UUIDs or timestamps between databases, test archival, or replace History.

Actions 52002166463 exhausted the all-Go namespace visibility budget before the Rust phase. The shared retry interval is 50 ms and each observation issues three reads. Wait 600 ms before each observation to stay below the default 10 visibility requests per second without changing server settings.

Actions 52003942652 passed at `f0a8887c2d17257b2f63079af2964e5a96030f79` based on `c65bc7f43`. Both Frontends returned eight events across five reverse pages, with WorkflowTaskFailed at event 4. Both reported Running then Completed. Missing execution, inverted time ranges on both lists, unknown scan field and malformed task token returned matching InvalidArgument messages. The missing-method negative control passed. No service change was needed for these cases.
