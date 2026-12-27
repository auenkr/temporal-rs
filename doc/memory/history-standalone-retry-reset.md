# Reset during standalone retry backoff

`t3/history-standalone-retry-reset` from `c2398281f`, verified at
`ea013d83cd2c4c77a63de36e08cb8ecc5211402c`. Actions `52133253973` passed
4/4: Go→Go `161204827256`, Go→Rust `161204827311`, Rust→Go `161204826884`,
Rust→Rust `161204827161`. Rust jobs checked formatting, five standalone retry
tests and locked server build. `standalone_retry`, `RETRY_OUTCOME=reset`,
disposable PostgreSQL, pinned Go `6f1263af4e13f70502187053004d4680d582e043`
peers except History, standalone operator commands enabled in the fixture.

The receiver resets a persisted scheduled attempt 2 before its 40s deadline.
Go `resetImmediately` and `applyReset` rewind the count but advance the stamp.
Rust previously returned Unimplemented. Retain the last failure, clear the
retry interval and source, record the reset ID, and enqueue immediate dispatch.
Replaying the same ID before pickup must not schedule another attempt.

Both mixed runs scheduled within the first reset RPC and started more than 38s
before the old deadline. SQL count/stamp/started stamp changed from 2/2/1 to
1/3/3. The old token also says attempt 1, but failed with NotFound before and
after the original and duplicated (+2s) timers. No extra delivery or CHASM
row change through old due +7s. The new token completed with the expected
result. A Rust unit test also exercises both old callbacks before pickup.

Default scheduled retry reset only. No claim for running or paused reset,
jitter, heartbeat clearing, option restoration, schedule-to-start timeout
recreation, physical timer deletion, or a concurrent reset/pickup race.
