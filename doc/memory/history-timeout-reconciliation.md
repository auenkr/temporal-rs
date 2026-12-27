# Standalone timeout and cancellation: M2 checklist

`0d560a759` was a queue snapshot, superseded by `3ff92bf58` and `a3241b646`.
Pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Existing evidence, not a new run:

| Scope | Actions | Result |
| --- | --- | --- |
| Same owner, Heartbeat and StartToClose | `52123298060` | 4/4 at `d008686d6` |
| Both takeover directions, both kinds | `52123297999` | 4/4 at `d008686d6`; retained rows and due time before pickup |
| Insufficient budget, same owner | `52123298021` | 2/4 at `d008686d6`; Go `161172919766`, `161172920025` failed response equality before SQL checks |
| Replacement budget check | `52125827056` | 4/4 at `7db68baa4`, identical Rust tree |
| Failure backoff, cancel and exhaust | `52123306721` | 8/8 at `8ecf3545c`; four cancellation jobs, not eight new timeout cases |

Thus 10/12 originally, 12 distinct cases covered after replacement, **not**
12/12 on one revision. Go StartToClose `161181015319` and Heartbeat `161181015397`
showed only a +25 estimated size change after stale completion, stable through
polling. Allow positive-to-positive size drift only with all other fields,
outcome and execution/CHASM columns unchanged. Do not hard-code +25.

1. `4451f3e5b` already has scheduled dispatch and failure swaps. Do not reimport
   `8c9b1e622` or replace the failure fixture. Take the six Rust file changes
   from `c05b27011..d008686d6` once, including eager admission and nonduplicate
   pickup timer arming. Non-eager `52128199725` passed separately (`b9285d0c0`).
2. Take timeout retry and selector hunks from `d008686d6`, budget file from
   `7db68baa4`. For cancellation `4ee99ae83` is notes only: use `072527c07`
   then `8ecf3545c` unless equivalent changes exist. Merge shared `standalone.rs`
   and retry tests; retain started-worker acknowledgment and scheduled immediate
   close. Compare raw rows after replay, not across replay (`52122217685`).
3. Merge the shared workflow once. Failure jobs alone cross owners × restart ×
   cancel/exhaust (8); each timeout mode crosses owners × kinds (4), no extra
   outcome/restart axes. Keep manual callers and exact marker gates, not branch
   push triggers. The combined tree is unverified here; no timeout-driven
   cancellation, budget takeover or unbounded non-delivery claim.
