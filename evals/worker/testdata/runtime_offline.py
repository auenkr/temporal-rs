import json
import sys
from pathlib import Path

root = Path(sys.argv[1]) / 'gggr'
def read(name):
    return json.loads((root / (name + '.json')).read_text())

before = read('before')
assert before == read('after') and before['worker']['impl'] == 'rust'
ids = read('runs')
assert set(ids) == {'cancel-job', 'control', 'targetX-1'} | {f'target-{i}' for i in range(1, 12)}
assert len(set(ids.values())) == 14
for name, run in ids.items():
    events = read(run)['events']
    types = [e['eventType'] for e in events]
    assert 'EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED' not in types
    if name == 'cancel-job':
        assert types[-1] == 'EVENT_TYPE_WORKFLOW_EXECUTION_FAILED'
        failure, = [e['activityTaskFailedEventAttributes']['failure'] for e in events if 'activityTaskFailedEventAttributes' in e]
        assert failure['message'] == 'batch journal unavailable before page dispatch'
        assert failure['applicationFailureInfo']['type'] == 'BatchJournalError'
        start, = [e['activityTaskStartedEventAttributes'] for e in events if 'activityTaskStartedEventAttributes' in e]
        worker = before['worker']
        assert start['identity'] == f"temporal-system@rust-worker-{worker['pid']}@{worker['namespace']}"
    else:
        assert not any(t.startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') and t != 'EVENT_TYPE_WORKFLOW_EXECUTION_STARTED' for t in types)
print('Database unavailable, scheduled batch activity failed closed, 13 open histories, zero cancellation events')
