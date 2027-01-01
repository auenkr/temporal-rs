# Fixture launch identity from an activity schedule

[Focused Actions 53030823365](https://github.com/auenkr/temporal-rs/actions/runs/53030823365)
passed at d261b70dfa9949b5bc9051fd7955a96a3c668d51 from 252182dba.
Use deployment-provider.yml with controller_lifecycle=contract and public_delete=false.
[Artifact 18355749369](https://github.com/auenkr/temporal-rs/actions/runs/53030823365/artifacts/18355749369)
includes schedule inputs, envelopes.tsv, launch.txt, legacy requests.tsv,
identity.txt and runner formatting. Pinned Go 6f1263af4e13f70502187053004d4680d582e043
uses auto-scaled-workers 782664acf475.

The [SDK test workflow](../../evals/worker/testdata/controller_identity_test.go)
forced a retry of launch-1 then scheduled launch-2. The first two attempts
returned identical namespace, workflow ID, run ID and activity ID via
activity.GetInfo. Only the activity ID changed for launch-2. The fixture
serializes that ordered string array as Go JSON, hex encodes its bytes and
sends the result as launch_id with v=1. Worker, attempt, task token and SDK
invocation ID are excluded.

Fresh processes restore the saved activity input and matching schedule
metadata and execute pinned Activities.InvokeWorker. Only a disposable copy
of the Lambda provider adds Payload. The in-memory SDK transport captures
the event body, including a retry after simulated acceptance and HTTP 503.
The [Rust consumer](../../rust/evals/controller_launch.rs) verified the first
three IDs matched and the fourth differed. Four simulated deliveries yielded
two exclusive file creations. A new consumer replayed all four with zero
new effects. This is a staged activity takeover using SDK test metadata,
without a live cluster, production failover or real Lambda delivery.

## Adoption constraints

- The [legacy control](worker-controller-lambda-identity.md) still sends an
  empty body. The fixture accepts empty as unkeyed and rejects unknown
  versions. Upgrade handlers before opting producers in. Legacy deliveries
  cannot be correlated with keyed events. Keep the mode stable for pending
  retries and drain old writers before relying on deduplication.
- Require unique activity IDs for the entire run or persist a unique launch
  sequence. Include a stable per-launch discriminator for fan-out. Carry the
  original key explicitly across rescheduling, reset or continue-as-new if
  those represent the same intent. Scope by durable namespace identity.
- Specify canonical encoding across languages. Hex exposes identifiers and
  the fixture's filename limit only supports short inputs. Use bounded opaque
  identifiers and a validated envelope for deployment. Couple the effect
  atomically to durable deduplication or use an idempotent downstream API.
- No AWS access, provisioning or production changes. Shared polling stays
  disabled, capacity remains 100 and live validation remains fail-closed.
