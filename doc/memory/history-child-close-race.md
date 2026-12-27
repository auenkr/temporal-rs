# Child completion versus parent termination

[Paired Actions 52123717110](https://github.com/auenkr/temporal-rs/actions/runs/52123717110/job/161174248964) passed at `ad7af5bb4cc0b007654868fac4a44a23475f9243`. The `history_record_child` eval uses three independent pending parent/child pairs before the existing duplicate fixture. It calls History directly for synthetic child completion and parent termination. No retry or replacement occurs between the two racing calls.

- Receipt first: pinned Go and Rust returned OK, one linked child completion at 10 with the exact supplied result, then terminal termination at 12.
- Termination first: both returned typed NotFound `workflow execution already completed` for receipt, no child completion and terminal termination at 10.
- Concurrent submission: termination won on both in this sample. The eval allows either ordered outcome, requiring exactly one matching completion iff accepted, one final termination with the supplied reason, contiguous IDs and no post-close events. Event numbers above are observations, not required scheduling.
- Exact closed receipt replay returned the same NotFound and the complete parent history stayed protobuf-equal immediately, after Go replacement and again after returning to Rust in the mixed lane. The control replaced Go with Go. All peers remained Go.

M2: cherry-pick `9be31646ec72a159ebf80ab201c610d3da489cc7` atop `4f51ac488` (same-child duplicate fixture). Skip branch trigger `ad7af5bb4`. No Rust change indicated. One race per lane, not a stress test or proof of lock overlap. Covers termination only, not timeout, reset redirection, or a process crash during a write.
