# PostgreSQL workflow creation conflicts

Dispatch Persistence with only reset_fences=postgres_creation. The runner uses
the postgres12 plugin and PostgreSQL 17.5 with the pinned v12 schema. It runs
only the creation comparison on disposable shards 80–88. The MySQL continuation
scenarios, load harness and lock controls are excluded.

Pinned Go uses the same conflict decoder for PostgreSQL and MySQL. Both
creation joins select the execution's last_write_version and the current
row's state, status and start time. The PostgreSQL query locks the current
row before joining the execution. No changes to SQL, locks or schema are
needed. Previously the Rust decoder filled missing start request IDs only
for MySQL. PostgreSQL now applies the same in-memory repair when reporting
current-run conflicts. Explicit map entries and serialized bytes are preserved.

The [nine MySQL fixtures](mysql-continue-rollback.md#mysql-creation-conflicts-on-older-records)
are shared. The test compares pinned Go and Rust on each identical database
row for BrandNew, UpdateCurrent and BypassCurrent. It checks the conflict
text, run and chain IDs, request event metadata, state, status, start time
in microseconds and version, plus unchanged execution and pointer rows.

[Actions 53038626118](https://github.com/auenkr/temporal-rs/actions/runs/53038626118)
passed at 56aa4ec4c. All 27 PostgreSQL cases matched pinned Go and both
tables stayed unchanged. No other store ran in this verification.
