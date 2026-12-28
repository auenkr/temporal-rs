# Why the strict clock opens earlier and how heartbeat timers move

## Reconstructing the three candidate misses in Actions 52187204433

Use event 19's offline persisted heartbeat H, deadline D = H + 65s and strict wait start W from the first three fields in each watcher file. W is immediately before the first target-two lookup after the fixture completes target one. The strict check expires at W + 30s. The watcher continues on its existing clock throughout. This analysis retains the original results in `scheduler-watcher-pickup.md` and the four earlier failures in `scheduler-watcher-deadlines.md`.

The fixture configures a jittered 25s callback retry and launches replacement History five seconds after the persisted callback due time, following offline database checks. It verifies callback success, reads the blocker close event, checks durable state and drains the first target before W. Below, use embedded `due` and `launch` from `overdue callback`, the first `blocker-attempt` start and `blocker-return` time. The final pre-wait column covers everything from iterator return to W. All times in seconds, rounded separately.

| Pair | History | H to due | Due to launch | Launch to read | Read | Return to W | W − H | D − W | Budget left at D |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| go-to-rust | Go → Go | 23.618 | 5.142 | 5.350 | 3.952 | 0.159 | 38.220 | 26.780 | 3.220 |
| go-to-rust | Go → Rust | 20.049 | 5.140 | 5.347 | 0.003 | 2.219 | 32.758 | 32.242 | −2.242 |
| rust-to-go | Go → Go | 22.903 | 5.121 | 5.333 | 3.765 | 1.327 | 38.449 | 26.551 | 3.449 |
| rust-to-go | Rust → Go | 20.011 | 5.124 | 5.330 | 4.108 | 0.136 | 34.709 | 30.291 | −0.291 |
| rust-to-rust | Go → Go | 24.629 | 5.107 | 5.325 | 3.596 | 0.116 | 38.773 | 26.227 | 3.773 |
| rust-to-rust | Rust → Rust | 21.631 | 5.103 | 5.327 | 3.811 | 0.122 | 35.993 | 29.007 | 0.993 |

Budget left at D is W + 30s − D. A negative value means the strict window closed before the heartbeat expired. Even the last candidate had only 992.799ms left for a mandatory 1000ms retry plus all processing. The all-Go lanes had more than 3s left. All three candidate misses were therefore determined by the time W was sampled, even assuming instantaneous timeout processing, pickup and target creation.

* Go → Rust opened 5.462s younger. The callback was due 3.569s earlier in heartbeat age and the read saved 3.948s (first attempt succeeded versus three Unavailable responses). A longer interval after the read offset 2.060s. The Actions line for `target=1 started` preceded the first drain by about 2.074s here. Its embedded event timestamp is the earlier workflow start.
* Rust → Go opened 3.741s younger. Due time contributed 2.893s and the shorter post-read interval another 1.191s, partially offset by a 0.343s longer read. The Go control spent about 1.195s between the target-one log and the first drain.
* Rust → Rust opened 2.780s younger. The 2.998s earlier due time dominated, with 0.214s longer read time. There was no consistent candidate acceleration in the blocker read. H to due includes the relative timing of two independent events and cannot be assigned entirely to jitter.

Go → Rust and Rust → Rust reached target two about 328ms and 72ms faster after D than their controls. Rust → Go was about 6ms slower. None approaches the 2.780–5.462s difference already present at W. The three candidate waits of 33.939s, 32.317s and 30.955s remain strict failures.

## Direct test of regeneration in Actions 52190177964

The earlier artifacts had no timer keys. One targeted comparison at `740e2148f6b96babfa2d9b357b4abb4f81c4db91` added an Actions Go overlay and a non-default Rust `eval-watcher-timers` feature. Both log the shard's existing key assignment. The fixture, timer arithmetic, 30s anchor, callback policy and all assertions were unchanged. The separate History import workflow triggered by the manifest path was canceled and supplies no evidence.

Join `watcher-key` in `07-history-*` and `08-history-*` by workflow run, event 19, attempt 1 and Heartbeat. Match `01-matching-go.log` event 19 attempt 2 to the watcher file by exact started timestamp. Every lane had two distinct attempt-one task IDs. The first requested start + 65s and was rounded to the next millisecond. It fell just before D because the worker had since persisted a heartbeat. On the replacement owner the second key requested **exactly D**. Its rounded time was behind the shard minimum in every case. Go `service/history/shard/task_key_generator.go` and Rust `shard/keys.rs` both assigned **cursor + 1ms**. The generated second key thus explains almost all the previously unallocated interval before the policy starts.

A is the second assigned time. C is the inferred retry calculation time from `watcher-pickup scheduled` minus the verified 1s backoff. The first three numeric columns are milliseconds. The remaining columns are seconds. T − W = (D − W) + (T − D).

| Pair | History | D − first assigned | A − D | C − A | D − W | T − D | Strict T − W |
|---|---|---:|---:|---:|---:|---:|---:|
| go-to-rust | Go → Go | 10.322 | 990.678 | 2.108 | 22.664 | 2.024 | 24.688 pass |
| go-to-rust | Go → Rust | 7.759 | 588.241 | 1.900 | 28.746 | 1.625 | **30.371 fail** |
| rust-to-go | Go → Go | 9.269 | 991.731 | 1.520 | 30.650 | 2.027 | **32.677 fail** |
| rust-to-go | Rust → Go | 5.925 | 995.075 | 1.339 | 22.544 | 2.026 | 24.570 pass |
| rust-to-rust | Go → Go | 15.414 | 985.586 | 1.366 | 32.277 | 2.010 | **34.288 fail** |
| rust-to-rust | Rust → Rust | 4.361 | 885.639 | 2.197 | 26.068 | 1.917 | 27.985 pass |

For example, Go → Rust task 4194336 was assigned 1798416995477000000ns. Task 5242880 then requested D = 1798416995484758764ns with cursor 1798416996072000000ns. It was assigned 1798416996073000000ns. The retry schedule was 1798416997074899951ns. Thus only 1.900ms separates assigned visibility from the inferred calculation clock. Key assignment does not timestamp individual queue reads or identify what last advanced the cursor.

**Run failed.** All six drained. The two failed Go controls expired before D. Go → Rust had 1.254s left at D, enough for the policy alone but short of the observed 1.625s. Its post-deadline recovery was 399ms faster than its control, while its strict window opened 6.082s younger. In the other two pairs the candidates opened 8.106s and 6.210s older and passed. The direction of the difference therefore changed across runs. The data establish a shared regeneration mechanism and different observed cursor positions. Two Rust key samples cannot establish a systematic language effect. Preserve the failures and avoid adjusting the deadline or delaying first completion.
