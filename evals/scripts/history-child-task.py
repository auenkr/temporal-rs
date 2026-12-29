"""Verify late child task responses for the focused parent-close experiment."""
import json
import os
from pathlib import Path
import sys

for side in ('go', 'rust'):
    folder = Path(sys.argv[1]) / 'history-peers' / side
    target = json.loads((folder / 'child_workflow' / 'history-baseline' / side / 'target.json').read_text())
    assert target['commit'] == os.environ['GITHUB_SHA']
    for service in ('frontend', 'history', 'matching', 'worker'):
        assert target['services'][service]['impl'] == (side if service == 'history' else 'go')
    held = set()
    for line in (folder / 'calls.jsonl').read_text().splitlines():
        row = json.loads(line)
        if not row['method'].endswith('/RespondWorkflowTaskCompleted'):
            continue
        controlled = row['workflow'].startswith('held-')
        if not controlled and row['code'] == 'OK':
            continue
        assert row['scenario'] == 'child_workflow' and row['caller'] == 'frontend', row
        assert row['peer'] == target['listener']['address'] == '127.0.0.1:7234', row
        assert (row['attempt'], row['scheduled'], row['started']) == (1, 2, 3), row
        assert row['code'] == 'Unknown' and row['service_code'] == 'NotFound', row
        assert row['message'] == 'Workflow task not found.', row
        if controlled:
            assert row['run'] and row['run'] not in held, row
            held.add(row['run'])
        print(side, 'held' if controlled else 'natural', row)
    assert len(held) == int(os.environ['ITERATIONS']), held
