# Optional controller lookup during Worker version reads

On base `49d14aaf2`, take `f4cccacca` then `43c215f0e` from
`t3/worker-version-controller`. Preserve the destination branch selector if
integrating the workflow. The first run 52303244372 passed the lifecycle test
but failed the formatting gate. The second commit applies the runner's rustfmt diff.

[Actions 52306693933](https://github.com/auenkr/temporal-rs/actions/runs/52306693933)
passed on `43c215f0e42d1e5f0bef7737dec384b724766a6a`, job 161766747818,
artifact 18055962165. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`
served Frontend, History and Matching. The public Go DescribeWorkerDeploymentVersion
path calls ClientImpl.DescribeVersion. Rust queries describe-wci through History
after reading version state, including when checking for missing queues.

- A randomized lookup returned version probe:configured. Both implementations
  found the primary scaling group there, with workflow and activity types and
  region fixture. Both accepted the dot and colon lookup forms across restart.
  The injected Rust provider checks the projection because the activity returns
  only queues. The harness compared the three queues against Go.
- Absent controllers left ordinary reads successful. A synthetic failing
  controller surfaced “controller probe failure” through Go and through one
  failed Rust activity attempt followed by workflow failure in each phase.
- Worker PIDs 38462 and 38631 handled 13 successful reads, two expected failures
  and four mock startup checks in total. Excluded histories grew from nine to
  nineteen with zero workflow and activity pollers. Four component tests,
  Clippy and formatting passed.

The fixture uses query-only synthetic workflows and a runner-injected provider.
It does not exercise live controller creation, provider credentials, scaling,
provider or scaler config payload fidelity, or exact cross-API error types.
Default Worker registration is unchanged.
