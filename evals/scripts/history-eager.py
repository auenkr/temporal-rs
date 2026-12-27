"""Join actual eager returns and Matching starts to completion tokens per run."""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys

results = Path(sys.argv[1])
expected = Counter(workflow_activity=1, child_workflow=1, cancellation=1, visibility_list=3)
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'


def delivery(name, row):
    assert row['run'] and row['id'] and row['event'] > 0 and row['attempt'] == 1, row
    return name, row['run'], row['id'], row['event']


persisted = {}
for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
    run = json.loads((results / (label + '.json')).read_text())
    assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
    assert [s['name'] for s in run['scenarios']] == list(expected)
    folder = results / 'history-peers' / side
    for scenario in run['scenarios']:
        assert scenario['status'] == 'passed' and len(scenario['latencies_ms']) == 1
        proof = json.loads((folder / scenario['name'] / 'history-baseline' / side / 'target.json').read_text())
        assert proof['commit'] == run['commit'] and proof['listener']['address'] == '127.0.0.1:7234'
        for service in ('frontend', 'history', 'matching', 'worker'):
            assert proof['services'][service]['pid'] == run['services'][service]['pid']
            assert proof['services'][service]['impl'] == (side if service == 'history' else 'go')
    requests, grants, starts, completions = [], [], [], []
    for line in (folder / 'calls.jsonl').read_text().splitlines():
        row = json.loads(line)
        name = row['scenario']
        assert name in expected and row['peer'] == '127.0.0.1:7234', row
        assert row['method'].startswith(prefix)
        method = row['method'][len(prefix):]
        if method not in ('RespondWorkflowTaskCompleted', 'RecordActivityTaskStarted', 'RespondActivityTaskCompleted'):
            continue
        assert row['code'] == 'OK' and not row['message'], row
        assert row['caller'] == ('matching' if method == 'RecordActivityTaskStarted' else 'frontend'), row
        if method == 'RespondWorkflowTaskCompleted':
            scheduled = row['requests'] or []
            for item in scheduled:
                assert item['eager'] is True, row
                requests.append((name, row['run'], item['id']))
            for grant in row['grants'] or []:
                assert grant['run'] == row['run'] and grant['id'] in [a['id'] for a in scheduled], row
                grants.append(delivery(name, grant))
        elif method == 'RecordActivityTaskStarted':
            starts.append(delivery(name, row))
        else:
            completions.append(delivery(name, row))
    print(side, 'requests', requests, 'returned', grants, 'matching', starts, 'completed', completions)
    assert Counter(key[0] for key in requests) == expected and len(set(requests)) == 6
    assert Counter(requests) == Counter(key[:3] for key in grants + starts)
    assert Counter(grants + starts) == Counter(completions)
    print(side, 'verified eager requests', len(requests), 'returned', len(grants),
          'Matching starts', len(starts), 'completions', len(completions))
    assert len({key[1] for key in completions}) == 6
    assert len(grants) == (6 if side == 'go' else 0), (side, grants)
    keys = [dict(Scenario=name, Run=run_id, Activity=activity, Scheduled=event,
                 Route='inline' if key in grants else 'matching')
            for key in completions for name, run_id, activity, event in [key]]
    raw = subprocess.check_output(['go', 'run', './scripts/testdata/eager_history.go', 'temporal_' + label],
                                  input=json.dumps(keys), text=True)
    rows = json.loads(raw)
    assert len(rows) == 6
    persisted[side] = rows
    print(side, 'persisted activity events', rows)

(results / 'history-peers' / 'activity-events.json').write_text(json.dumps(persisted, indent=2) + '\n')


def event_ids(rows):
    return Counter((r['Scenario'], r['Activity'], r['Scheduled'], r['Started'], r['Completed'], r['Next'])
                   for r in rows)


assert event_ids(persisted['go']) == event_ids(persisted['rust']), persisted
