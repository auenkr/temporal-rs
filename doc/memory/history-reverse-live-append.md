# Reverse History while the same branch grows

The relay eval at a7b9fa750 used a completed execution. In pinned Go
6f1263af4e13f70502187053004d4680d582e043, service/history/api/
getworkflowexecutionhistoryreverse/api.go obtains the last transaction
and version-history tip on the first page. Continuations validate the branch
and pass the saved persistence token and event bound to GetHistoryReverse
in get_history_util.go. The last returned ID minus one becomes the next
bound. Appending to the same branch should leave the original tip intact.

Use a unique queue without a poller. Started and scheduled share a batch,
then two signals create singleton batches. Save a size-one page, append a
signal, replace History, then append another signal before resuming. Across
the three swaps the saved tips are 4, 6 and 8. Check every page against
the earlier forward read, including the final [2,1] batch and exhaustion.
Check the saved tip and moving bound on each cursor. Replay the original
bytes with an explicit run and large limit, then require a fresh reverse
read to match the enlarged forward history through 6, 8 and 10.

This tests committed appends between requests on one open PostgreSQL
execution. It does not exercise a branch change or a write racing a read.

[Actions run 53034250865](https://github.com/auenkr/temporal-rs/actions/runs/53034250865)
passed at 50b40042f. Go-only and Rust → cold Rust → Go → Rust both logged
replay=ok for all three tip pairs. No gaps, duplicates or newer events
appeared in resumed pages. No runtime change was needed.
