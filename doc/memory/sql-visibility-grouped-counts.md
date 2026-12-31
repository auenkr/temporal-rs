# SQL visibility grouped workflow counts

Dispatch Persistence with only visibility_grouped_counts enabled.
[Focused run 52939048068](https://github.com/auenkr/temporal-rs/actions/runs/52939048068)
passed TestRustVisibilityGroupedCounts on PostgreSQL lib/pq and pgx, MySQL
and SQLite at bfc9e9038. The shared fixture has five Go and five Rust
writes. Four workflows are running, two each are completed, failed and
timed out. Two running rows lack Keyword01. All have NULL namespace division.

Each driver compares nine filters grouped separately by ExecutionStatus and
TemporalNamespaceDivision. Compare sorted protobuf groups to include payload
metadata without requiring SQL group order. Also check explicit totals and
decoded buckets, rejecting duplicates. A missing namespace division produces
one empty-string bucket for nonempty results, while a filter with no matches
returns count zero and no groups. Go's sqlplugin/visibility.go special-cases
this field. Do not generalize that conversion to every nullable attribute.

Numeric, short and full enum names can share a status list. Repeated status
values do not multiply counts. IS NULL and IS NOT NULL are valid predicates.
A literal NULL inside IN or in equality and an unknown numeric status in IN
are rejected. Both implementations returned matching error types and text.
All 72 successful-query comparisons and 12 rejection comparisons agreed.
No production SQL or schema change was needed.
