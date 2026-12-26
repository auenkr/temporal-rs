# Frontend quota recovery after SIGKILL

Dispatch `frontend-trace.yml` with `scenario=frontend_crash` and `strict=false`. The disposable Actions fixture uses the same namespace, quota settings and assertions as `frontend_rejoin`. Only the separate Frontend peer on loopback port 7333 is killed. The harness reaps it, checks the OS wait status for SIGKILL and matches its PID against the listener proof. The primary retains its PID and listener. The restarted peer must have a new PID and own the original address. Both Admin DescribeCluster responses must agree on two Frontends before loss and again after rejoin. While solo, the survivor must report one Frontend and pass cluster health checks.

Actions 52018407627 passed at `192af31c87e6545b7d6a172e779dd75709e76c7d`. Each topology used separate databases and pinned Go History, Matching and Worker. The artifact includes `crash.txt`, listener proofs, phases and method/status traces for both ports under `pairs/frontend_crash/<primary>` for homogeneous runs and `mixed/<primary>` for mixed runs.

| Primary | Killed and restarted peer | Observed time to one member |
| --- | --- | ---: |
| Go | Go | 5369 ms |
| Rust | Rust | 5359 ms |
| Go | Rust | 5373 ms |
| Rust | Go | 5356 ms |

All four matched the Go control. Each primary held one workflow poll, then two while solo, then one after rejoin. The primary admitted two, four and two visibility scans respectively. The peer admitted two scans when present. The per-host registration burst stayed at two. The ten primary and six peer rejections matched the expected typed details, initial headers and messages. The missing-method negative control passed.

Each elapsed value is one observation from initiating SIGKILL through process reaping and the first successful one-member probe, sampled at approximately 250 ms intervals. These are neither failure-detection guarantees nor measurements of quota refresh time. The same cached bucket is exercised after allowing 61 seconds for lazy refresh and 2.2 seconds for refill. The fixture does not kill a host with outstanding polls, partition the network or test simultaneous losses.

The graceful `frontend_rejoin` regression also passed all four topologies at the same revision in Actions 52018448373. No additional service change was required.
