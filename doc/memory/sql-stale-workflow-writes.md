# SQL stale workflow writes

Dispatch Persistence with reset_fences=sql_stale. This selects just the
PostgreSQL 17.5 and MySQL 8.4 stale-write comparison. Go and Rust use the
same rows and the request state bytes produced by pinned Go. No history
batches are supplied, so the test isolates the current-run checks.

Go common/persistence/sql/execution.go uses the request's decoded state
to choose the previous run. On a mismatch, execution_util.go reads the
current blob through WorkflowExecutionStateFromBlob, which accepts both
Proto3 and Json. Rust used the binary-only wire decoder for the incoming
state and the current row. For JSON the SQL path now uses the persistence
descriptor to decode the same subset of fields as the binary path. It
does not rewrite stored bytes or weaken the range or run checks.

Shards 90–93 pair stored and incoming Proto3 and Json in all four ways.
Each checks an update with a stale run, a bypass of the actual current
run, a stale reset, a reset with a stale explicit current mutation even
though the reset itself matches, and a bypass reset of the current run.
The comparison includes the conflict text, request event metadata, run
and chain IDs, state, status, start time and current-row version. Unlike
the creation join, these methods take the version from current_executions.
Both execution and pointer tables must remain unchanged. The initial fixtures
use Go's current protobuf JSON encoder, not historical enum aliases.

[Actions 53039313193](https://github.com/auenkr/temporal-rs/actions/runs/53039313193)
passed at 08c063de0. All 20 cases on each engine matched Go, including the
mixed encodings. Both tables remained unchanged for all 40 comparisons.

## Historical enum names

Pinned api-go 870a9983c75f internal/protojson/json_unmarshal.go unmarshalEnum
tries the canonical name, then prepends the enum type and converts the
combined spelling to screaming snake case. The generic Go FromString
helpers alone do not cover this JSON behavior. Rust now retries failed
WorkflowExecutionState JSON decoding with recognized aliases normalized
only in state, status and requestIds[*].eventType. The full persistence
message and the SQL projection use the same descriptor. Original storage
bytes, literal IDs, numeric fields and unrelated message types are untouched.

Shards 94–98 extend sql_stale with stored PascalCase, incoming PascalCase,
lower camel case on both sides, short uppercase strings with snake_case
field names, and an unrecognized nested event. The latter must fail as
Unavailable at the SQL transaction boundary. Check the serialized state
and status separately because the conflict reports columns instead.

[Actions 53040161070](https://github.com/auenkr/temporal-rs/actions/runs/53040161070)
passed at e3056a230 on both stores. Each engine matched 40 conflict responses
and five unknown-event rejections. Execution and current rows stayed intact.
