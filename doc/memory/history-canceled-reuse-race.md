# Concurrent local reuse after acknowledged cancellation

`52219410601` used one successor after cancellation. `52133926260` raced
successors after successful completion. Combine the former's canceled token
checks with the latter's two warmed clients and typed conflict guard. Require
one winner, one AlreadyExists naming that winner, no second eager delivery on
winner replay, two retained runs and unchanged canceled execution and node
rows across replacement and successor completion. The barrier synchronizes
client submissions, not database lock acquisition. No replica work.

Base `34217422c` plus `65d61d36` (local equivalent of `e5f29403e`, pick only
once). The race helper is shared with the successful-predecessor test.

Actions `52221973532`, paired job `161489785535`, passed at
`d9299d1d9cb22fc503ac596db5ea15ae5cd4c4d5`. The all-Go lane ran three
Go restarts; the Rust History lane covered Rust → Rust, Rust → Go and
Go → Rust with Go peers. Each case retained the canceled outcome and close
time, kept the winner current and rejected stale completion and cancellation
acknowledgment with NotFound both before and after the winner completed.

M2: after the sequential canceled-reuse fixture, take the selector in
`evals/cmd/evals/main.go` and changes in `history_standalone_reuse_token.go`
from `d9299d1d9`. Add `history_standalone_reuse_race.go` only if absent.
Keep any existing successful-predecessor race selector. Append
`history_standalone_canceled_race` once to the `history-reuse-cancel.yml`
matrix. Omit `history-canceled-reuse-race.yml` entirely. Only this new
selector ran; this is not verification of the expanded matrix.
