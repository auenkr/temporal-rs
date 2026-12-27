"""Join actual eager returns and Matching starts to completion tokens per run."""
from collections import Counter
import json
import os
from pathlib import Path
import sys

results = Path(sys.argv[1])
expected = Counter(workflow_activity=1, child_workflow=1, cancellation=1, visibility_list=3)
controls = ["eager-optout", "eager-disabled", "eager-denied", "eager-malformed", "eager-error"]
expected.update(controls)
versioned = ["eager-legacy", "eager-assigned"]
expected.update({name: 2 for name in versioned})
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'


def delivery(name, row):
    assert row['run'] and row['id'] and row['event'] > 0 and row['attempt'] == 1, row
    return name, row['run'], row['id'], row['event']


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
            if name in versioned and scheduled:
                assert row["versioned"] and row["build"] == name, row
                assert [(a["id"], a["compatible"]) for a in scheduled] == [("default", False), ("compatible", True)], row
                assert [a["id"] for a in row["grants"] or []] == ["compatible"], row
            for item in scheduled:
                assert item['eager'] == (name != 'eager-optout'), row
                requests.append((name, row['run'], item['id']))
            for grant in row['grants'] or []:
                assert grant['run'] == row['run'] and grant['id'] in [a['id'] for a in scheduled], row
                grants.append(delivery(name, grant))
        elif method == 'RecordActivityTaskStarted':
            starts.append(delivery(name, row))
        else:
            completions.append(delivery(name, row))
    print(side, 'requests', requests, 'returned', grants, 'matching', starts, 'completed', completions)
    assert Counter(key[0] for key in requests) == expected and len(set(requests)) == sum(expected.values())
    assert Counter(requests) == Counter(key[:3] for key in grants + starts)
    assert Counter(grants + starts) == Counter(completions)
    assert Counter(key[0] for key in starts) == Counter(controls + versioned)
    assert Counter(key[0] for key in grants) == expected - Counter(controls + versioned)
    logs = ''.join(path.read_text() for path in (results / (label + '-logs')).glob('*matching-go.log'))
    for mode in ('denied', 'malformed', 'error'):
        assert logs.count(f'eager grant control {mode} eager-{mode}-') == 1, mode
    print(side, 'verified eight inline grants, seven fallback starts and fifteen completions')
