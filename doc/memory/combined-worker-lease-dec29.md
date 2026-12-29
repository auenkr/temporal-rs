# Combined History and Worker lease verification

Base `b3834b924` contains `829fde410` and the namespace reporter. Runtime
`281db8dc8` brings over global grouping, per-queue shutdown and the exhaustive
shutdown request cleanup from `643478831`. Skip this pick when integrating
`981a6084c` through the Worker branch. It already includes `9f6e5bfed` with
the same reporting code. Keep one group per concurrently started queue set
and retain the consolidated queue bindings. No History or startup edits.

Both Actions runs tested `6b8d4070c3af359f8bcea1bc2a1dbfb7b1f8ac0b`
against Go `6f1263af4e13f70502187053004d4680d582e043` in disposable PostgreSQL.

## [Global aggregation, 4/4](https://github.com/auenkr/temporal-rs/actions/runs/52445300115)

Go Frontend and Matching stayed up. Each row covers a separate startup.

| Worker | History | Artifact | Run retained through renewal and expiry |
|---|---|---|---|
| Go | Go | 18114511373 | 01a2c0075cb170f38019544f8c9c7897 |
| Rust | Go | 18114591200 | 01a2c00a51ae7db7979870cb6cbd8991 |
| Go | Rust | 18115075891 | 543aa5737d0e4a0d9d0eb08e460eaa28 |
| Rust | Rust | 18113208873 | 47b821ed6b164877a7603b4e250be69d |

Default, DLQ and parent-close pollers shared one UUID with three distinct
stable instance keys. List and Describe agreed. Automatic beats 55–65 seconds
apart extended the 90-second lease by 55–65 seconds in the same CHASM run.
Each final ShuttingDown timestamp fell inside the Worker stop interval and
retained identity, PID, start time, queue, group and key. The active deadline
was unchanged after stop. The same root became inactive with zero logical
timers within 30 seconds of that deadline. Peer PIDs stayed fixed. The three
jobs building Rust each passed 42 workflow library tests.

## [Namespace shutdown, 3/3](https://github.com/auenkr/temporal-rs/actions/runs/52445300097)

All Go, Rust Worker with Go peers, and all Rust passed. At 35 seconds the
lease expires between automatic beats. The second beat must use a different
run under the same group and instance key. Shutdown preserved that second
deadline and the second run expired in place. Both Rust Worker jobs also
passed the public Frontend lease takeover check.

Go global uses the disposable temporal-system namespace. Rust global uses
an isolated evals-global namespace with worker-batch enabled. These checks
cover graceful stop and observable state. They do not measure packet counts,
live queue changes, crash recovery or a production rollout.
