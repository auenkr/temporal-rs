# Hourly GitHub Actions cache cleanup

The [workflow](../../.github/workflows/cache-cleanup.yml) runs at minute 23 of each UTC hour once present on the default branch. GitHub may delay scheduled runs. Manual dispatch defaults to a dry run. Explicitly clear `dry_run` to delete eligible caches. Scheduled and manual runs share a concurrency group so a second run cannot interrupt a running sweep.

The cutoff is fixed at job execution time minus ten hours in UTC. Only `last_accessed_at < cutoff` qualifies. Exactly ten hours is retained. Creation time orders pages and has no role in eligibility. The initial repository listing has no key or ref filter. Each page requests 100 entries. The job snapshots the full listing by numeric ID before deleting anything to avoid shifting page boundaries itself.

For each candidate, the job lists its ref and key again, following pages until the exact ID is found or the results end. GitHub can return prefix matches. A different ID is never substituted. A changed key, ref or access timestamp skips deletion. The job deletes only by numeric cache ID. A missing ID or delete-time 404 counts as gone. Other API failures fail the job. A recheck and delete are separate API calls, so a concurrent access in that interval can still race deletion. Concurrent cache churn can also shift offsets. Later hourly sweeps revisit remaining entries.

The log and step summary show the cutoff and entry counts and bytes for scanned, eligible, refreshed, gone, would delete and deleted. Eligible overlaps its outcomes. Gone includes external evictions and does not count as space reclaimed by this job. The job makes one listing request per page, at least one extra listing per candidate and up to one delete per candidate. Rate limits can interrupt large sweeps.

Only the repository Actions cache REST endpoint is used. The workflow grants `actions: write`, performs no checkout, runs inline Python from the workflow, and never evaluates key or branch names as code. Artifacts and workflow logs are outside its scope.

## Disposable verification

[Controls job 162982542550](https://github.com/auenkr/temporal-rs/actions/runs/52665065604/job/162982542550) at 90b26c6fa ran the same sweep functions with a fake API, no checkout and empty permissions. The disposable workflow is removed in the final branch. Both modes scanned 201 entries on three pages and found five eligible (603 bytes). The exact cutoff and one microsecond newer were retained. One microsecond older qualified. A second-page ID matched after 100 unrelated prefix matches. A refreshed entry and a replacement ID were skipped. Dry run issued no deletes and reported three candidates (402 bytes). Simulated deletion handled an eviction 404 and reported two successes (202 bytes). No live caches were modified. The real API and scheduler were not exercised.
