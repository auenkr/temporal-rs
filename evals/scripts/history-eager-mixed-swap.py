"""Require one mixed delivery window and one replacement completion window per lane."""
import json
import os
from pathlib import Path
import sys

results = Path(sys.argv[1])
matching_first = os.environ["EVALS_SCENARIO"] == "history_eager_matching_first"
partial = matching_first or os.environ["EVALS_SCENARIO"] == "history_eager_mixed_partial"
phases = ['mixed-deliver', 'mixed-complete']
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
duplicate = 'invalid activityID or activity already timed out or invoking workflow is completed'
activities = [('first', 5), ('middle', 6), ('last', 7)]


def check_lane(label, source, target):
    run = json.loads((results / f'{label}.json').read_text())
    assert run['commit'] == os.environ['GITHUB_SHA'] and run['status'] == 'passed'
    assert [s['name'] for s in run['scenarios']] == phases
    assert all(s['status'] == 'passed' and len(s['latencies_ms']) == 1 for s in run['scenarios'])
    folder = results / 'history-peers' / label
    owners = []
    for phase, impl in zip(phases, (source, target)):
        proof = json.loads((folder / phase / 'history-baseline' / impl / 'target.json').read_text())
        assert proof['commit'] == run['commit'] and proof['listener']['address'] == '127.0.0.1:7234'
        assert proof['go'] == '6f1263af4e13f70502187053004d4680d582e043'
        for service in ('frontend', 'history', 'matching', 'worker'):
            process = proof['services'][service]
            assert process['impl'] == (impl if service == 'history' else 'go')
            if phase == phases[0] or service != 'history':
                assert process['pid'] == run['services'][service]['pid']
        owners.append(proof['services']['history']['pid'])
    assert owners[0] != owners[1]
    logs = ''.join(p.read_text() for p in (results / f'{label}-logs').glob('*matching-go.log'))
    assert logs.count('eager grant control mixed eager-mixed-') == 1
    calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
    relevant = []
    for row in calls:
        assert row['scenario'] in phases and row['method'].startswith(prefix), row
        method = row['method'][len(prefix):]
        if method in ('RespondWorkflowTaskCompleted', 'RecordActivityTaskStarted', 'RespondActivityTaskCompleted'):
            assert row['peer'] == '127.0.0.1:7234', row
            assert row['caller'] == ('matching' if method == 'RecordActivityTaskStarted' else 'frontend'), row
            relevant.append((row['scenario'], method, row['code'], row['message']))
    ok = ('OK', '')
    # The Go peer wrapper observes converted service errors. The fixture also
    # checks the public typed NotFound and exact message for each replay.
    boundary = [(phases[0], "RespondActivityTaskCompleted", *ok),
                (phases[1], "RespondActivityTaskCompleted", "Unknown", duplicate)] if partial else []
    assert relevant == [
        (phases[0], 'RespondWorkflowTaskCompleted', *ok),
        (phases[0], 'RecordActivityTaskStarted', *ok),
        *boundary,
        *[(phases[1], 'RespondActivityTaskCompleted', *ok)] * (3 - int(partial)),
        *[(phases[1], 'RespondActivityTaskCompleted', 'Unknown', duplicate)] * 3,
        (phases[1], 'RespondWorkflowTaskCompleted', *ok),
    ], relevant
    rows = [r for r in calls if 'run' in r]
    assert len(rows) == 9 + int(partial) and rows[0]['run'] and len({r['run'] for r in rows}) == 1
    assert rows[0]['requests'] == [{'id': name, 'eager': True} for name, _ in activities]
    assert not rows[-1]['requests'] and not rows[-1]['grants']
    def identity(task):
        assert task['run'] == rows[0]['run'] and task['attempt'] == 1
        return task['id'], task['event']
    assert list(map(identity, rows[0]['grants'])) == activities[::2]
    assert identity(rows[1]) == activities[1]
    committed = activities[1:2] if matching_first else activities[:int(partial)]
    pending = [a for a in activities if a not in committed]
    assert list(map(identity, rows[2:-1])) == committed * 2 + pending + activities
    print(label, owners, 'inline=5,7 Matching=6 completed=3 duplicate-NotFound=', 3 + int(partial), "before-crash=", committed)


check_lane('baseline', 'go', 'go')
check_lane('go_to_rust', 'go', 'rust')
check_lane('rust_to_go', 'rust', 'go')
if partial:
    check_lane("rust_to_rust", "rust", "rust")
