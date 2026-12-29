# Cold ReapplyEvents redelivery on integrated History

On `b7e67b45a` take `413fe74f7` then `a656b1538`. Earlier cold Rust
run 52187830241 was on a separate candidate. The integrated fixture had
Go-only successor selection and newer warm listener and JSON proofs.
Those proofs remain intact. Manual dispatch accepts successor go or rust
and defaults to go. No History runtime change was needed.

The two pushes used identical fixture and runtime code. Only the workflow
successor selection differed. GitHub denied manual dispatch with HTTP 403,
so the second push selected the Go control. Do not pool their revisions as
strict common-revision evidence. Pin `6f1263af4e13f70502187053004d4680d582e043`.

| Warm to cold | Actions | Job | Artifact |
| --- | --- | --- | --- |
| Go to Rust | [413fe74f7](https://github.com/auenkr/temporal-rs/actions/runs/52454892795) | 162269588740 | 18118315074 |
| Rust to Rust | [413fe74f7](https://github.com/auenkr/temporal-rs/actions/runs/52454892795) | 162269589347 | 18117461270 |
| Go to Go | [a656b1538](https://github.com/auenkr/temporal-rs/actions/runs/52455010663) | 162269966244 | 18116612836 |
| Rust to Go | [a656b1538](https://github.com/auenkr/temporal-rs/actions/runs/52455010663) | 162269965793 | 18117268105 |

Each phase sent missing workflow (NotFound), local version (OK), duplicate
foreign batch (OK), then single foreign replay (OK) directly to History.
Signal counts were 0/0/1/1 then 1/1/2/2. SQL record versions were 2/2/3/3
then 3/3/4/4. Shard range rose from 1 to 2, requested IDs stayed empty
and the pending workflow task remained at event 2. SQL physical signal
node IDs progressed from none to 3 to 3,4. The original event 3 protobuf
stayed equal across takeover and event 4 matched the signal attributes.

The first delivery to each owner adds one event. Warm duplicates add none.
This is owner-local deduplication on running global workflows with transition
history disabled. It does not establish durable deduplication across owners
or behavior for other event types.
