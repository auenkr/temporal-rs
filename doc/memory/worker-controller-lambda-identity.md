# Lambda launch identity across retries and activity restart

[Focused Actions 53030330860](https://github.com/auenkr/temporal-rs/actions/runs/53030330860)
passed on 2108a44bc91fe3ba0c9c0ae412b03247cfe558dd from a79f7d881.
Use deployment-provider.yml with controller_lifecycle=contract and public_delete=false.
[Artifact 18357235845](https://github.com/auenkr/temporal-rs/actions/runs/53030330860/artifacts/18357235845)
includes requests.tsv, identity.txt, the original provider sources, module.txt
and runner formatting. Go 6f1263af4e13f70502187053004d4680d582e043
pins auto-scaled-workers 782664acf475. All 12 [lifecycle cases](worker-controller-aws-lifecycle.md)
also matched.

The [activity harness](../../evals/worker/testdata/controller_identity_test.go)
restored one serialized InvokeWorkerActivityRequest in three processes using
pinned Activities.InvokeWorker in the SDK test environment. The only AWS
configuration loader in the disposable provider copy was replaced with an
[anonymous in-memory transport](../../evals/worker/testdata/controller_identity.go).
This exercises a controller activity process restart and reissue. It does
not demonstrate that a live Temporal workflow schedules a retry.

The SDK sent an asynchronous Event with empty payload, no client context
and no query parameters. RequestContext holds namespace, deployment and
build, which the Lambda provider ignores. No logical launch key reached
the event. Amz-Sdk-Invocation-Id repeated on the SDK retry after simulated
acceptance followed by HTTP 503. Reissuing the same input in a fresh process
changed that header. A distinct launch with identical input changed it again.

| Stage | Cumulative fake acceptances | Unique SDK IDs | Cumulative keyed effects |
| --- | ---: | ---: | ---: |
| First launch and SDK retry | 2 | 1 | 1 |
| Same launch after restart | 3 | 2 | 1 |
| Separate launch to same target | 4 | 3 | 2 |
| Replay full trace again | 4 | 3 | 2 |

The [fake consumer](../../rust/evals/controller_identity.rs) models one delivery
per accepted request and reprocesses the entire trace on each start. Real
Lambda delivery counts are unknown. The target alone collapses both launches.
Even a transport observer using SDK IDs would count three. The two correct
effects require the fixture's out-of-band launch-a and launch-b labels.
Exclusive file creation is itself the simulated effect, so the last replay
creates nothing. This does not make arbitrary external side effects atomic.

To support deduplication, persist a unique scoped ID per logical launch
before the first send, retain it across all retries and recovery, and
deliver it in a versioned event envelope understood by the handler. Distinct
launches must receive separate IDs even with identical inputs. Commit the
key and effect atomically or use a downstream idempotency key, retaining
records through the replay window. The pinned empty event cannot supply
this contract. No runtime changes, AWS access or provisioning were needed.
