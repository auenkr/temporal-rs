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
