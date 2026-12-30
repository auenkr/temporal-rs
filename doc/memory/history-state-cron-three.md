# Three-attempt cron retry snapshot recovery

Dispatch `history-state-backfill.yml` with `cron_three=true`. The Go
source has a cron schedule and three total attempts. The two fixtures
use worker application failures and unpolled run timeouts respectively.
Each inserts the fourth run into every position of every three-run
permutation. The reset cron run is canceled by worker command.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/workflow/retry.go` counts the original run as attempt
one. Both first and second closes carry IN_PROGRESS. Retries start at
attempts two and three with one- and two-second delays. Attempt three
closes with MAXIMUM_ATTEMPTS_REACHED and still links to a cron start
at attempt one. Every start inherits the schedule and policy.

When attempt two arrives after the reset but before attempt three,
the current start and incoming close must agree on the missing ID.
Rust checks the newer owner's clock, schedule, policy, reset attempt,
continued failure presence and retained result. Only NotFound for that
intermediate can bypass the ancestry read. A present run must still
pass the ordinary walk. The HistoryV2 caller cannot opt into this
exception. Policies above three attempts and non-retryable type lists
remain outside combined cron recovery.

[Run 52816086815](https://github.com/auenkr/temporal-rs/actions/runs/52816086815)
on 5d3cd8473 passed formatting, thirteen Rust tests and all four paired
jobs. Each receiver logged 24 distinct orders for failures and 24 for
timeouts, fetching 192 chain histories once apiece. No predecessor
became current. Duplicates and replay after stale rejection retained the
canceled reset run, attempts, policy, schedule, links, failure details,
branches and decoded SQL events. Stale attempt three returned Aborted
without a refetch or checked SQL row changes.
