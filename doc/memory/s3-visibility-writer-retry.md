# S3 visibility writer recovery

At 50a705965 the Rust visibility provider could query S3 but routed every
archive request to filestore. With an enabled S3 configuration, Archive
now writes the same four keys as pinned Go 6f1263af4. Workflow type comes
before workflow ID, and close time precedes start time under each. Keys
use UTC seconds. The protobuf JSON body retains nanosecond precision.

[History archival cross-read 53042724729](https://github.com/auenkr/temporal-rs/actions/runs/53042724729)
passed on 657cc67f8. The loopback fixture rejects PUT three once per run
with HTTP 400 so SDK retries cannot hide the partial state. Go checks
exactly two type keys before handoff, then four keys after two complete
replays by the other writer. Each download must equal the original
protobuf, including workflow ID wf/雪 and both fractional timestamps.
The logs confirm both Go-to-Rust and Rust-to-Go recovery.

This covers default overwrites. Publication is not atomic. The caller
must retry the same record after failure. Rust reports upload failures
as Unavailable. This fixture does not establish per-error retry policy,
optional metadata hash deduplication, S3 history writes or live AWS behavior.

## Optional content-aware writes

[Run 53044387372](https://github.com/auenkr/temporal-rs/actions/runs/53044387372)
passed at 1b43b6e48. History now passes the namespace setting
`history.enablevisibilityarchivalrecorddeduplication` to the S3 writer.
It defaults to false. The ordinary archive API retains unconditional PUTs.

When enabled, each key gets an independent HEAD. A missing object or
nonmatching metadata requires PUT. Other lookup failures stop the write.
The metadata key `temporal-visibility-record-sha256` contains lowercase hex
SHA-256 over deterministic protobuf bytes. Generated Rust BTreeMaps keep
search attributes sorted. Hashing JSON would depend on serializer output.

The loopback test enables the option directly on both providers. Pinned Go
checks metadata and protobuf equality for both handoffs. Including the
injected failed PUT, each run reaches three attempts before handoff, five
after repairing only the two missing keys, and nine after changing history
length from 42 to 43. Identical retries add zero PUTs. The default control
reaches eleven attempts after two four-key replays and requires no HEAD.
The check and write are separate operations, so concurrent writers may
still upload duplicate content. Live namespace reconfiguration and cloud
permissions are outside this test.

## Concurrent writers

[Run 53045355862](https://github.com/auenkr/temporal-rs/actions/runs/53045355862)
passed at 035654661. TestRustS3Concurrent compares Go/Go and Go/Rust
using the same loopback fixture. A per-key barrier prevents either PUT
from committing before both writers have observed a missing key. For
changed records the fake store orders the writes so history length 42
wins both close indexes and 43 wins both start indexes. This is an
induced interleaving, not an S3 conflict resolution guarantee.

Each pair issued eight initial PUTs, even with identical records. For
identical records, retries issued none. For different records, the test
explicitly chose length 43 for replay. Go repaired the control and Rust
repaired the mixed case with two PUTs each. Go checked all four decoded
records and their metadata hashes before and after repair. Further Go
replays issued no PUTs. No production change was needed. Callers still
need to choose the authoritative record and retry after writers quiesce.
