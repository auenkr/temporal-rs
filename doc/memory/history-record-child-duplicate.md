# Concurrent same-child completion receipt

[Paired Actions 52120940258](https://github.com/auenkr/temporal-rs/actions/runs/52120940258/job/161165409861) passed at `671135ad6cd057eddfb6babe88cd3a8c8097c731`. With the real child still waiting, two goroutines released from one barrier sent cloned identical requests directly to History on 127.0.0.1:7234. Pinned Go and Rust with Go peers each returned one empty OK and one nil response with typed NotFound `Pending child execution not found.` No winner ordering or retries are assumed.

Both lanes observed initiation 5, start 6 and exactly one completion 10. The fixture pins that event ID, both links, child workflow/run and exact `direct-completion` payload before natural closure, after immediate exact replay, after replay on each owner and after parent close. The pending row disappeared before the child returned `hello`. Exact, actual-close and current-run replay preserved parent SQL version 10 and next event 14 on the original owner and after History-only replacement with Go. The parent returned the direct payload.

M2: apply `4f51ac4886bb349dcf69b53481b4b6ffbc990fe3` on top of the direct receipt eval (`a3c6aab77`, `11a7391e4`); skip workflow-only `671135ad6`. No production mismatch found. One paired iteration, not a stress test: the barrier synchronizes client submissions but does not guarantee simultaneous server lock acquisition. Replacement occurs after the race, not mid-request.

## Combined History verification

The fixture from `4f51ac488` matches `671135ad6` byte for byte. Only the source branch trigger differed, so M2 used the existing manual workflow. Actions `52167083953` passed at `6c170bcfd` on `wip/m2-child-race`. Artifact `17999626275` shows one OK and one typed NotFound on each owner, with one completion event 10 linked to initiation 5 and start 6. All three replay forms preserved parent SQL version 10 and next event 14 before and after History replacement. This strengthens the existing direct receipt evidence for the same RPC.
