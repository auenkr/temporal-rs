# Matching zero-rate resume and fairness overrides

[Focused Actions 52999147692](https://github.com/auenkr/temporal-rs/actions/runs/52999147692)
on f20eaf2c6 passed pinned Go 6f1263af4 and the Rust Matching swap. Use
`matching_dispatch` with one iteration and raw dispatch disabled.

Go frontend validators accept an explicit zero. In service/matching/ratelimit_manager.go
a missing rate clears the API limit, whereas a present zero blocks dispatch.
GetPerKeyLimit divides the interval by the effective weight from fairness_util.go.
The override wins over the task weight. The existing equal-budget check and
weighted ordering check alone cannot distinguish these two sources.

The third bounded case sets the queue to zero and the default key rate to 3 RPS.
Tasks request H=3 and L=1. Overrides set H=1 and L=3. After observing four
worker identities, the fixture requires two seconds without poll returns and
checks the 72-task backlog again. A queue-only update to 100 RPS must retain
both overrides and the key cap, and release the pending polls despite their
1 RPS worker setting.

Go and Rust resumed in 1.119 and 1.122 seconds respectively. Both delivered
27 L tasks in the first 36. The 36 L deliveries at 9 RPS spanned 2.892 and
2.889 seconds with burst credit. Both batches took about 10.697 seconds overall.
All three cases per server delivered 216 distinct first attempts and drained
to zero. No production difference was observed. This fixture changes the
whole-queue cap while waiting, leaving the key configuration fixed.
