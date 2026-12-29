"""Compare literal missing targets and independently observed deletion controls."""
import json
import os
from pathlib import Path
import sys

assert __debug__ and os.environ['DESCRIBE_PROBE'] == 'true'
root = Path(sys.argv[1])
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
details = [{'type_url': 'type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure'}]
targets = {
    '01a2c025-328f-7e58-948d-ef1e24d71d2d': '38067496-fb5a-4c8b-8f83-16994e4ae5e2',
    '01a2c025-3290-767f-b376-9f2f6e8f254d': 'e2898d84-63f7-4588-b702-7e8ee11831f5',
    '83ff0237-22a5-4f82-8b43-6143b8042a23': '400e58b8-ab77-42b9-b4e8-a258436096be',
    'c4b4b4b6-8d7e-4a87-9e7b-21ed1196c1d5': 'bf3bedb0-17ff-423d-8b36-1f0dbddf74dc',
}
results = []
for side, label in [('go', 'baseline'), ('rust', 'rust_history')]:
    folder = root / 'history-peers' / side
    report = json.loads((root / (label + '.json')).read_text())
    assert report['commit'] == os.environ['GITHUB_SHA'] and report['status'] == 'passed'
    assert [(s['name'], s['status']) for s in report['scenarios']] == [('queue_executors', 'passed')]
    proof = json.loads((folder / 'queue_executors' / 'history-baseline' / side / 'target.json').read_text())
    assert proof['commit'] == report['commit'] and proof['go'] == '6f1263af4e13f70502187053004d4680d582e043'
    assert proof['listener']['address'] == '127.0.0.1:7234' and int(proof['listener']['inode']) > 0
    for name in ('history', 'frontend', 'matching', 'worker'):
        service = proof['services'][name]
        assert service['impl'] == (side if name == 'history' else 'go')
        assert service['pid'] == report['services'][name]['pid'] > 0
    calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
    deleted = {(folder / ('running-' + flag)).read_text(): flag for flag in ('true', 'false')}
    assert len(deleted) == 2 and not deleted.keys() & targets.keys()
    rows = [r for r in calls if r['method'] == prefix + 'DescribeWorkflowExecution' and r['code'] != 'OK']
    assert {r['run'] for r in rows} == targets.keys() | deleted.keys()
    for run in sorted(targets.keys() | deleted.keys()):
        sdk = json.loads((folder / (run + '.json')).read_text())
        workflow = targets.get(run, sdk['workflow'])
        message = f'workflow execution not found for workflow ID "{workflow}" and run ID "{run}"'
        assert sdk['workflow'] == workflow and sdk['run'] == run and sdk['namespace']
        assert sdk['type'] == '*serviceerror.NotFound' and sdk['code'] == 'NotFound'
        assert sdk['message'] == message and sdk['details'] == details
        deletes = [r for r in calls if r['method'] == prefix + 'DeleteWorkflowExecution' and r['run'] == run]
        assert len(deletes) == int(run in deleted)
        for row in (r for r in rows if r['run'] == run):
            assert row['caller'] == 'frontend' and row['scenario'] == 'queue_executors' and row['peer'] == '127.0.0.1:7234'
            assert row['ns'] and row['namespace'] == sdk['namespace'] and row['workflow'] == workflow
            if deletes:
                delete = deletes[0]
                assert delete['code'] == 'OK' and delete['workflow'] == workflow and delete['ns'] == row['ns']
                assert calls.index(delete) < calls.index(row)
            assert row['code'] == 'Unknown' and row['type'] == sdk['type'] and row['message'] == message
            assert row['wire'] == row['semantic'] == {'code': 5, 'message': message, 'details': details}
            results.append(dict(side=side, running=deleted.get(run), row=row, sdk=sdk))
        print(side, workflow, run, 'running=' + deleted.get(run, 'absent'), 'Unknown wire=5 semantic=5 SDK=NotFound detail=NotFoundFailure SQL=0/0 visibility=0')
(root / 'describe-probe.json').write_text(json.dumps(results, indent=2) + '\n')
