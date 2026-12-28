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
Verification pending. Omit the temporary caller on integration.
