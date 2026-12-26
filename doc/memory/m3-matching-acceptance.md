# Matching acceptance

Run `matching-acceptance.yml` on Actions. A push to the isolated acceptance
branch runs it, and the workflow supports manual dispatch once present on the
default branch. Both deployments use separate fresh PostgreSQL 17.5 default and
visibility stores, the embedded service configuration and the empty dynamic
configuration. There is no matrix tuning, server overlay or Rust eval feature.
The harness uses four History shards, loopback and `--allow-no-auth`. This
checks production Matching defaults in a disposable single-host deployment,
without claiming TLS, authentication, failover or multi-member coverage.

The all-Go control and Rust Matching candidate use the same pinned Go binary
for History, Frontend and system Worker. At startup and after each scenario
verify the executable inode and exact single-service command for every PID,
the unique listener on 7235 and unchanged peer PIDs. Cluster readiness also
requires one member per ring. Both restarts must replace the Matching PID.

The official Go SDK checks workflow results and activity history counts,
signals, queries and updates. The official Rust SDK example covers duplicate
start, missing query, signal, query, result and replay. Restart Matching with
a live workflow, then with a confirmed pending task on each of 24 queues.
Keep the existing 45-second backlog completion bound. Repeat the activity and
Rust SDK probes after restart. Compare the same ten rows on both deployments.
The uploaded artifact contains the two JSON reports, service logs, process and
socket evidence, binary hashes and comparison. Timings are descriptive.

## First release comparison

Actions 51931389892, job 160561005307, artifact 17906508715 at `4edcaf0e`
passed all ten rows for each deployment (22 iterations per deployment).
Matching PIDs went from 30763 to 30981 to 31086 for Go and from 31161 to
31334 to 31438 for Rust. The three Go peer PIDs stayed fixed within each
trial. Both SDKs completed before and after the two restarts. The 24-queue
restart scenario took 4.312 s on Go and 2.125 s on Rust including setup. The
slowest of three post-restart activity workflows on Rust took 1.783 s versus
53 ms on Go. Keep raw samples for investigation. The sample is too small for
a latency claim and is separate from the functional checks.
