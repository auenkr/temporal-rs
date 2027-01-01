"""Check independent execution evidence, including the rejected boundary."""
import json
import os
from pathlib import Path
import re
import uuid

root = Path(os.environ['RESULTS'])
history_arm = os.environ.get('HISTORY_ARM', 'gggr')
assert history_arm in ('gggr', 'grgr')
arm = root / history_arm
size = int(os.environ['CHECKPOINT_BYTES'])
phase = os.environ['OUTAGE']
log, = arm.glob('*-worker-rust.log')
text = log.read_text()
measurement, = re.findall(r'synthetic checkpoint JSON=(\d+) serialized=(\d+)', text)
assert int(measurement[1]) == size and int(measurement[0]) < 1048576
listed = [int(i) for i in re.findall(r'synthetic listing page=(\d+)', text)]
assert listed == list(range(3 if size > 1048576 else 6)), listed
print(phase, 'checkpoint JSON and wire bytes', measurement, 'visibility pages', listed)
if size <= 1048576:
    # Successful cases also run the complete pinned SDK and SQL checkers.
    raise SystemExit(0)


def read(name):
    return json.loads((arm / f'{name}.json').read_text())

before = read('before')
assert before == read('after') and before['worker']['impl'] == 'rust'
ns = before['worker']['namespace']
ids = read('runs')
assert set(ids) == {'control', 'targetX-1', 'cancel-job'} | {f'target-{i}' for i in range(1, 12)}
assert len(set(ids.values())) == 14
job = ids['cancel-job']
assert read('batch')['state'] == 'BATCH_OPERATION_STATE_FAILED'
events = read(job)['events']
assert events[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_EXECUTION_FAILED'
start, = [e['activityTaskStartedEventAttributes'] for e in events if 'activityTaskStartedEventAttributes' in e]
assert start['attempt'] == 1 and start['identity'] == f"temporal-system@rust-worker-{before['worker']['pid']}@{ns}"
failure, = [e['activityTaskFailedEventAttributes']['failure'] for e in events if 'activityTaskFailedEventAttributes' in e]
assert failure['message'] == 'batch page save checkpoint is 1048577 bytes, limit is 1048576 bytes'
assert failure['applicationFailureInfo']['type'] == 'BatchJournalError' and failure['applicationFailureInfo']['nonRetryable']
pages = json.loads((root / 'pages.json').read_text())
assert [p['page'] for p in pages] == list(range(2 if phase == 'before' else 3))
assert all(p['job'] == job and p['attempt'] == 1 and not p['replayed'] and len(p['members']) == 2 for p in pages)
assert all(p['token'] == (pages[i-1]['outgoing'] if i else '') for i,p in enumerate(pages))
selected = {r:w for p in pages[:2] for w,r in p['members']}
assert len(selected) == 4 and set(selected) <= {ids[f'target-{i}'] for i in range(1,12)}
rows, denied = map(json.loads, (root/'outcomes.txt').read_text().splitlines())
assert not denied and len(rows) == 4 and {r['target'] for r in rows} == set(selected)
for row in rows:
    run = row['target']
    expected = str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job:cancel:{selected[run]}:{run}'))
    assert row['job_run'] == job and row['attempt'] == 1 and row['confirmed'] and not row['recovered']
    assert row['winner'] == row['request'] == expected
assert sorted(re.findall(r'Dispatching journal cancellation ([0-9a-f-]{36})', text)) == sorted(r['request'] for r in rows)
for name,run in ids.items():
    if run == job:
        continue
    events = read(run)['events']
    calls = [e['workflowExecutionCancelRequestedEventAttributes'] for e in events if 'workflowExecutionCancelRequestedEventAttributes' in e]
    if run in selected:
        assert selected[run] == ns+'-'+name and len(calls) == 1
        assert calls[0]['identity'] == 'batch-canceler' and calls[0]['cause'] == 'scoped cancellation'
        assert events[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED'
    else:
        assert not calls and not any(e['eventType'].startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') and e['eventType'] != 'EVENT_TYPE_WORKFLOW_EXECUTION_STARTED' for e in events)
print('oversize nonretryable, zero terminal credit, four confirmed prefix effects, nine open including both controls')
