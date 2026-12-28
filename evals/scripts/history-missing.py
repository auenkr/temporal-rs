"""Check each deletion against its own request, preserving literal PEERS rows."""
import argparse
from copy import deepcopy
import json
import os
from pathlib import Path

prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
details = [{'type_url': 'type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure'}]


def check(calls, sdks):
    deleted = [r for r in calls if r['method'] == prefix + 'DeleteWorkflowExecution']
    missing = [r for r in calls if r['method'] == prefix + 'DescribeWorkflowExecution' and r['code'] != 'OK']
    for r in deleted + missing:
        assert r['scenario'] == 'queue_executors' and r['caller'] == 'frontend' and r['peer'] == '127.0.0.1:7234', r
    assert len(sdks) == 2 and set(sdks) == {r['run'] for r in missing} == {r['run'] for r in deleted}
    assert len({s['workflow'] for s in sdks.values()}) == 2
    for run, sdk in sdks.items():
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
            # The Go peer wrapper sees a converted error. Keep the gRPC finish independent.
            assert row['code'] == 'Unknown' and row['message'] == expected and row['type'] == sdk['type'], row
            for status in ('wire', 'semantic'):
                assert row[status] == {'code': 5, 'message': expected, 'details': details}, row
    return missing


def controls(calls, sdks, run):
    other = next(key for key in sdks if key != run)
    wrong_message = sdks[other]['message']
    mutations = [
        ('delete', 'workflow', sdks[other]['workflow']), ('delete', 'run', other),
        ('describe', 'workflow', sdks[other]['workflow']), ('describe', 'run', other),
        ('describe', 'ns', 'wrong-namespace'), ('describe', 'message', wrong_message),
        ('describe', 'code', 'NotFound'), ('wire', 'code', 2), ('semantic', 'code', 2),
        ('wire', 'message', wrong_message), ('semantic', 'message', wrong_message),
        ('wire', 'details', []), ('wire', 'details', [{'type_url': 'wrong-detail'}]),
        ('wire', 'details', [dict(details[0], value='AQ==')]), ('semantic', 'details', []),
        ('sdk', 'run', other), ('sdk', 'workflow', sdks[other]['workflow']),
        ('sdk', 'code', 'Unknown'), ('sdk', 'details', []), ('sdk', 'message', wrong_message),
    ]
    rejected = []
    for target, field, bad in mutations:
        rows, clients = deepcopy((calls, sdks))
        delete = next(r for r in rows if r['method'] == prefix + 'DeleteWorkflowExecution' and r['run'] == run)
        row = next(r for r in rows if r.get('run') == run and 'wire' in r)
        obj = {'delete': delete, 'describe': row, 'wire': row['wire'],
               'semantic': row['semantic'], 'sdk': clients[run]}[target]
        assert obj[field] != bad
        obj[field] = bad
        try:
            check(rows, clients)
        except AssertionError:
            rejected.append(dict(target=target, field=field, replacement=bad))
        else:
            raise AssertionError(f'accepted wrong {target}.{field} for {run}')
    return rejected


if not __debug__:
    raise RuntimeError('assertions required')
parser = argparse.ArgumentParser()
parser.add_argument('root', type=Path)
parser.add_argument('--regression', action='store_true')
args = parser.parse_args()
revision = os.environ['PRODUCER' if args.regression else 'GITHUB_SHA']
results = []
for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
    folder = args.root / 'history-peers' / side
    report = json.loads((args.root / (label + '.json')).read_text())
    assert report['commit'] == revision and report['status'] == 'passed' and report['label'] == label
    assert [s['name'] for s in report['scenarios']] == ['queue_executors']
    assert report['scenarios'][0]['status'] == 'passed'
    proof = json.loads((folder / 'queue_executors' / 'history-baseline' / side / 'target.json').read_text())
    assert proof['commit'] == revision and proof['listener']['address'] == '127.0.0.1:7234'
    assert proof['go'] == '6f1263af4e13f70502187053004d4680d582e043' and int(proof['listener']['inode']) > 0
    for name in ('history', 'frontend', 'matching', 'worker'):
        service = proof['services'][name]
        assert service['impl'] == (side if name == 'history' else 'go')
        assert service['pid'] == report['services'][name]['pid'] > 0
    calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
    runs = {(folder / ('running-' + flag)).read_text(): flag for flag in ('true', 'false')}
    sdks = {run: json.loads((folder / (run + '.json')).read_text()) for run in runs}
    missing = check(calls, sdks)
    if args.regression:
        assert len(missing) == 2
    for run, running in runs.items():
        row = next(r for r in missing if r['run'] == run)
        rejected = controls(calls, sdks, run) if args.regression else []
        print(side, 'running', running, 'verified', row, 'rejected', len(rejected))
        results.append(dict(side=side, running=running, observed=row, sdk=sdks[run], rejected=rejected))
if args.regression:
    evidence = dict(producer=revision, run=os.environ['RUN'], artifact=os.environ['ARTIFACT'],
                    digest=os.environ['DIGEST'], validator=os.environ['GITHUB_SHA'], cases=results)
    Path('missing-regression.json').write_text(json.dumps(evidence, indent=2) + '\n')
