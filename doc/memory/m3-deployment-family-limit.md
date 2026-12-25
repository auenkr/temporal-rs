# Deployment version registration at the queue-family limit

`worker/m3-system-handoff` combines b823593b and 7092c373. The M7 system
workflow plan calls for takeover and cross-replay. The deployment version
validator previously rejected a new family at capacity as `Unimplemented`.
The pinned Go deployment client distinguishes `errMaxTaskQueuesInVersion`
and reads `MaxTaskQueuesInVersionFailureDetails`. The summary lets it
rule out families missing from a full version. A false negative can block
an existing family. Duplicates keep `errNoChange` and a different type in
an existing family still passes the family-count check.

The Rust validator mirrors `validateRegisterWorker` and the Go server's
`task_queue_family_summary.go`. The empty summary is present at zero.
For positive counts the 1% Bloom filter uses the pinned Go library's sizing,
two zero-seeded Murmur3 x64 128-bit hashes (name bytes and name bytes with
one extra byte of value 1), wrapping index arithmetic and signed 64-bit
protobuf words. Bit setting is independent of family iteration order.
The summary counts families, not individual task types. Rust uses the
`murmur3` crate, with no schema or shared polling changes.

The Go test overlay exposes the pinned summary builder. The deployment-version
case checks the type, message, retry flag, decoded summary and unchanged
version state on rejection. It uses the existing Go and Rust Worker swaps,
accepted registrations, revision propagation and both history replayers.
Rejected validators do not themselves create accepted update history, so
live response assertions are essential alongside replay. This comparison
uses isolated deployment queues and does not certify shared production polling.

Actions on 8837c374 passed Worker components 51840183532, namespace
replication 51840183440 on PostgreSQL and MySQL, CI 51840183572, scanner
51840183519, Frontend 51840183549, client 51840183559 and formatting
51840183491. SDK job 160269433425 passed deployment-version in 13.85s.
Rust returned a present empty summary at zero. For one and two families,
Go and Rust respectively returned 10 and 20 bits, seven hashes and words
75 and 288458. These live examples cover single-word filters only.

## Multiword handoffs and failure encoding

The initial decoded comparison missed an encoding difference. In Actions
51849567274, job 160299022820, Rust matched the binary expectation but Go
returned `json/protobuf` at one family. The pinned SDK uses its default
failure converter even when the client prefers binary workflow inputs.
The fix changes only this rejection's detail payload. Go's protobuf JSON
writer may insert spaces after commas depending on the test executable.
Compare the raw Go reply against the default Go converter, and the raw Rust
reply against the same oracle with only the expected JSON compacted. Never
rewrite actual bytes. Check the payload metadata and data, then compare
binary protobuf bytes from decoded details against the pinned Go summary.

Twelve additional successful registrations close version runs. After 6, 7,
13 and 14 families, reject another family on Rust and Go and return to Rust.
Require the version state to remain identical. The Go builder selects UTF-8
names that set both neighboring bits at 63/64 and 127/128. Both engines
replayed all 20 closed version runs. Combined SDK job 160315386121 reported
58, 68, 125 and 135 bits respectively. At seven families the signed words
were `[-5061227359795122722, 9]`. At fourteen they were
`[-3020177252905789908, -8163986537396783224, 55]` in both runtimes.

Standalone 57005d64 passed Worker 51851839401 and CI 51851839346.
Integration a713ab0b includes reset repair 6df7d39d and passed Worker
51851843700 and CI 51851843655. Its earlier checkpoint 279406a7 passed
all eight divergent reset cases in 51850300093, both namespace stores in
51850258413 and scanner 51850258377. Only the deployment detail encoder
and takeover test changed after that checkpoint. Shared polling stays guarded.
