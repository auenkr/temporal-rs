# Observed child FIFO row across idle unload and reload

[Actions 52506840616](https://github.com/auenkr/temporal-rs/actions/runs/52506840616/job/162442446297)
passed both idle experiments at `4ab62ab045476619b0834ac9d3b1cbb7bd1273b1`,
artifact 18140048811. The passive 110-second deletion check still missed
on both sides. This run measured an actual unload and reload separately
from the [source analysis of guarantees](history-child-cleanup-bounds.md).

## Control

The disposable fixture used Go History and the previous task-before-gap
ordering control for priority partition 1. Each replacement reported task 1,
one explicit acknowledgement, level 1 and deletion inactive. The original
row remained in all 111 passive samples. This variant omits the fresh probe
and second workflow entirely. The routing log recorded just the original
child write and the replacement reader logged no second acknowledgement.

After the first five-second quiet poll the fixture left the queue untouched
for 330 seconds. Only read-only SQL observations were made during that
window. The default idle threshold remained five minutes. The first stop
for each exact physical name had cause Idle. DescribeTaskQueuePartition
with OnlyIfLoaded returned FailedPrecondition and ForceLoadTaskQueuePartition
reported WasUnloaded. No force unload was used.

## Results

| Matching receiver | Child run | Idle stop UTC on 2026-12-29 | Final sample after initial quiet poll |
| --- | --- | --- | --- |
| Rust | 01a2c185-8a0d-7a35-a5e1-4c7957fb5c20 | 11:23:05.673 | 410.126 s |
| Go | 01a2c18b-fd0b-7389-9c63-9bea6829b93c | 11:30:08.395 | 410.128 s |

The two child-idle.jsonl traces agree at every phase.

| Phase | Lease range ID | Persisted ACK | Original task row |
| --- | ---: | ---: | --- |
| After passive miss | 2 | 100000 | present |
| Unloaded | 2 | 100000 | present |
| Cold reload, before poll | 3 | 100000 | present |
| After five-second direct poll | 3 | 100000 | present |
| After another 75 seconds | 3 | 200000 | present |

Every present row matched the pre-crash digest of the full storage key
and serialized task. Both direct polls returned no task. The later jump
to 200000 was progress over an unused allocation range without an
additional explicit task acknowledgement. The final samples establish
retention through one idle cycle and a later checkpoint. They do not
establish indefinite retention, behavior on scanner expiry or results
for other stores. The previous failed runs remain unchanged. The
temporary caller was removed after this one isolated run.
