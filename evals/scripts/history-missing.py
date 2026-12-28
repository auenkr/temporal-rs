"""Check each deletion against its own request, preserving literal PEERS rows."""
import json
import os
from pathlib import Path
import sys

root = Path(sys.argv[1])
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
details = [{'type_url': 'type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure'}]
for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
    folder = root / 'history-peers' / side
    report = json.loads((root / (label + '.json')).read_text())
    assert report['commit'] == os.environ['GITHUB_SHA'] and report['status'] == 'passed'
    assert [s['name'] for s in report['scenarios']] == ['queue_executors']
    proof = json.loads((folder / 'queue_executors' / 'history-baseline' / side / 'target.json').read_text())
    assert proof['commit'] == report['commit'] and proof['listener']['address'] == '127.0.0.1:7234'
    for name in ('history', 'frontend', 'matching', 'worker'):
        service = proof['services'][name]
        assert service['impl'] == (side if name == 'history' else 'go')
        assert service['pid'] == report['services'][name]['pid'] > 0
    calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
    deleted = [r for r in calls if r['method'] == prefix + 'DeleteWorkflowExecution']
    missing = [r for r in calls if r['method'] == prefix + 'DescribeWorkflowExecution' and r['code'] != 'OK']
    for r in deleted + missing:
        assert r['scenario'] == 'queue_executors' and r['caller'] == 'frontend' and r['peer'] == '127.0.0.1:7234', r
    runs = {(folder / ('running-' + flag)).read_text(): flag for flag in ('true', 'false')}
    assert len(runs) == 2 and set(runs) == {r['run'] for r in missing} == {r['run'] for r in deleted}
    for run, running in runs.items():
        sdk = json.loads((folder / (run + '.json')).read_text())
        assert sdk['run'] == run and sdk['namespace'] and sdk['workflow'] and run
        expected = f'workflow execution not found for workflow ID "{sdk["workflow"]}" and run ID "{run}"'
        assert sdk['type'] == '*serviceerror.NotFound' and sdk['code'] == 'NotFound', sdk
        assert sdk['message'] == expected and sdk['details'] == details, sdk
        deletes = [r for r in deleted if r['run'] == run]
        assert len(deletes) == 1 and deletes[0]['code'] == 'OK', deletes
        for row in (r for r in missing if r['run'] == run):
            assert calls.index(deletes[0]) < calls.index(row)
            assert row['ns'] and row['ns'] == deletes[0]['ns'] and row['namespace'] == sdk['namespace']
            assert row['workflow'] == deletes[0]['workflow'] == sdk['workflow']
            assert row['code'] == 'Unknown' and row['message'] == expected and row['type'] == sdk['type'], row
            assert row['wire'] == row['semantic'] == {'code': 5, 'message': expected, 'details': details}, row
            print(side, 'running', running, 'verified', row)
