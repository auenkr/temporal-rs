# Cross-language takeover after standby rejoin at two of three

Manual worker-restore-live.yml path `peer-midtakeover` extends 606182f8a. The two directions have separate evidence against pinned Go 6f1263af4e13f70502187053004d4680d582e043.

* Rust to Go passed in 246.53 seconds in [52628614452](https://github.com/auenkr/temporal-rs/actions/runs/52628614452/job/162860984549) at 097240775, artifact 18189484642. Rust PID 20573 was killed. Go PID 22136 resumed restore 06148527-5c91-4181-ba05-bdf9cd96f03b.
* That run failed overall. Before Go could be replaced, standby History rejected the first execution at namespace version 0 when version 1 was required. The standby log shows two handler entries for transport-2 and one success. The strict request count caught the retry before takeover. The fixture now waits for matching standby Admin restore metadata and allows two configured one-second registry refresh intervals before starting work. This is a settling interval, not a direct History cache read.
* Go to Rust passed in 238.63 seconds in [52630983900](https://github.com/auenkr/temporal-rs/actions/runs/52630983900/job/162869016637) at 8f4b411fd, artifact 18192189206. Go PID 20354 was killed. Rust PID 21890 resumed restore 58c9cc47-9f06-484c-a09a-c54bde1f8eef. Only the missing direction ran after the setup change. Final manual dispatch includes both.

Both passing arms removed standby after page one, processed page two on active alone, and rejoined standby while RUNNING. A fresh SQL heartbeat retained the second checkpoint. After SIGKILL the replacement used a new barrier directory and presented the exact 170-byte token before release. History required the successor identity on schedule 5 attempt two with heartbeat timeout, then completion on attempt one. The original start time and three processed with zero skipped were preserved.

Handler ingress and successful effects matched independently. Active received all three once and standby received only first and last. No backfill or duplicates appeared during ten seconds of follow-up. Both Admin records converged to identical COMPLETED version 4. The closed run retained 18 events and no SQL activity rows.

This is scoped process replacement on disposable PostgreSQL with Go Frontends, Go registration fixture, explicit Rust discovery and per-host placement. The Operator job stays parked. Stock polling guards are unchanged. Ring reassignment, simultaneous owners and interruption inside a refresh RPC are outside this test.
