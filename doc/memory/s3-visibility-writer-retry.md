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
