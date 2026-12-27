# Direct History shard administration

Base 68ee3ba3, Go 6f1263af. The History handler passes no initial shard to
GetOrCreateShard, but both persistence managers still install a creation
callback. The SQL store's nil-callback NotFound branch is not the RPC contract.
On fresh PostgreSQL, expect an unowned range-zero row even for -1, 0 and
INT32_MAX. Closing an absent controller entry is a successful no-op. In contrast,
DescribeHistoryHost with INT32_MAX checks the controller upper bound.

`history-shard-admin.yml` selects `history_shard_admin` in the paired History
job. It uses separate databases, Go peers and traced direct port 7234 calls.
DescribeHistoryHost with shard 1 requests acquisition; listing the ID alone
does not establish that acquisition has finished. Wait for a changed owner,
one range increment and a complete protobuf match against the SQL row. A
background acquisition can race the first read after close, so do not require
an observable interval without ownership. The test does not simulate failover
between hosts or a database outage. These are source-derived expectations,
not a passing Actions result; check the final branch run before relying on it.
