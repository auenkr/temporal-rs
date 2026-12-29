"""Join fresh deletion controls to unmodified PEERS calls and test the joins."""
from collections import Counter
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
from uuid import UUID

if not __debug__:
    raise RuntimeError('assertions required')

PREFIX = '/temporal.server.api.historyservice.v1.HistoryService/'
DELETE = PREFIX + 'DeleteWorkflowExecution'
DESCRIBE = PREFIX + 'DescribeWorkflowExecution'
DETAIL = [{'type_url': 'type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure'}]


def keys(rows):
    return Counter(json.dumps(row, sort_keys=True) for row in rows)


def check(calls, events, states, iterations):
    assert iterations > 0 and len(states) == iterations * 2
    assert keys(calls) == keys(e['call'] for e in events)
    assert {e['run'] for e in events} == set(states)
    assert len({s['workflow'] for s in states.values()}) == len(states)
    assert len({(s['ns'], s['namespace']) for s in states.values()}) == 1
    assert Counter(s['running'] for s in states.values()) == {True: iterations, False: iterations}
    for run, state in states.items():
        assert run == state['run'] == str(UUID(run))
        assert state['ns'] == str(UUID(state['ns'])) and state['namespace'] and state['workflow']
        assert type(state['running']) is bool and state['status'] == ('1' if state['running'] else '2')
        assert state['visibility'] == 0 and state['rows'] == '0|0'
        message = f'workflow execution not found for workflow ID "{state["workflow"]}" and run ID "{run}"'
        expected = dict(code=5, message=message, details=DETAIL)
        assert state['sdk'] == expected and state['type'] == '*serviceerror.NotFound'
        matches = [e for e in events if e['run'] == run]
        assert len(matches) >= 2
        for index, event in enumerate(matches):
            call = event['call']
            assert event['workflow'] == state['workflow'] and event['ns'] == state['ns']
            assert call == dict(scenario='queue_executors', caller='frontend', peer='127.0.0.1:7234',
                                method=DESCRIBE if index else DELETE, code='Unknown' if index else 'OK',
                                message=message if index else '')
            if index:
                assert event['namespace'] == state['namespace'] and event['type'] == state['type']
                assert event['wire'] == event['semantic'] == expected


def controls(calls, events, states, iterations):
    check(calls, events, states, iterations)
    rejected = []
    for name in ('call', 'state', 'order', 'workflow', 'status', 'wire', 'code', 'details',
                 'payload', 'semantic', 'sdk', 'rows', 'visibility'):
        trace, records = deepcopy(events), deepcopy(states)
        event = next(e for e in trace if e['call']['method'] == DESCRIBE)
        state = records[event['run']]
        if name == 'call':
            trace.remove(event)
        elif name == 'state':
            del records[event['run']]
        elif name == 'order':
            trace.reverse()
        elif name == 'workflow':
            event['workflow'] = next(s['workflow'] for s in records.values() if s != state)
        elif name == 'status':
            state['status'] = '2' if state['running'] else '1'
        elif name == 'wire':
            del event['wire']
        elif name == 'code':
            event['wire']['code'] = 2
        elif name == 'details':
            event['wire']['details'] = []
        elif name == 'payload':
            event['wire']['details'][0]['value'] = 'AQ=='
        elif name == 'semantic':
            event['semantic']['message'] += '!'
        elif name == 'sdk':
            state['sdk']['code'] = 2
        elif name == 'rows':
            state['rows'] = '0|1'
        else:
            state['visibility'] = 1
        try:
            check(calls, trace, records, iterations)
        except (AssertionError, KeyError):
            rejected.append(name)
        else:
            raise AssertionError('accepted ' + name)
    return rejected


def verify(root, side, label):
    folder = root / 'history-peers' / side
    report = json.loads((root / (label + '.json')).read_text())
    assert report['commit'] == os.environ['GITHUB_SHA'] and report['status'] == 'passed'
    scenarios = {s['name']: s for s in report['scenarios']}
    focus = os.environ['EVALS_SCENARIO'] == 'history_peer_sidecars'
    if focus:
        assert sorted(s['name'] for s in report['scenarios']) == ['child_workflow', 'queue_executors']
    for name in ('queue_executors', 'child_workflow'):
        assert scenarios[name]['status'] == 'passed'
        proof = json.loads((folder / name / 'history-baseline' / side / 'target.json').read_text())
        assert proof['commit'] == report['commit'] and proof['go'] == '6f1263af4e13f70502187053004d4680d582e043'
        assert proof['listener']['address'] == '127.0.0.1:7234' and int(proof['listener']['inode']) > 0
        for service, target in proof['services'].items():
            assert target['impl'] == (side if service == 'history' else 'go')
            if focus or service == 'history':
                assert target['pid'] == report['services'][service]['pid'] > 0
        assert {'history', 'frontend', 'matching', 'worker'} <= proof['services'].keys()
    calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
    calls = [r for r in calls if r['scenario'] == 'queue_executors' and r['caller'] == 'frontend'
             and (r['method'] == DELETE or (r['method'] == DESCRIBE and r['code'] != 'OK'))]
    events = [json.loads(line) for line in (folder / 'describe-calls.jsonl').read_text().splitlines()]
    states = {p.stem.removeprefix('deleted-'): json.loads(p.read_text()) for p in folder.glob('deleted-*.json')}
    rejected = controls(calls, events, states, len(scenarios['queue_executors']['latencies_ms']))
    print('Describe', side, 'deletions', len(states), 'Unknown wire=5 semantic=5 SDK=5',
          'NotFoundFailure SQL=0/0 visibility=0 rejected', len(rejected))
    return dict(states=states, events=events, rejected=rejected)


root = Path(sys.argv[1])
results = {side: verify(root, side, label) for side, label in [('go', 'baseline'), ('rust', 'rust_history')]}
(root / 'describe-check.json').write_text(json.dumps(results, indent=2) + '\n')
