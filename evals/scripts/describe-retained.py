"""Join the four literal saved-union messages to the original PEERS archive."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile

assert __debug__ and os.environ['GITHUB_ACTIONS'] == 'true'
revision = '7dd31d2951043e7793bda996d8aecbf97c2b25fb'
pin = '6f1263af4e13f70502187053004d4680d582e043'
api = 'repos/' + os.environ['GITHUB_REPOSITORY'] + '/actions/'
sources = {}


def archive(run, artifact, name):
    def metadata(path):
        return json.loads(subprocess.check_output(['gh', 'api', api + path]))
    producer = metadata(f'runs/{run}')
    item = metadata(f'artifacts/{artifact}')
    assert producer['conclusion'] == 'success' and producer['run_attempt'] == 1
    assert item['workflow_run']['id'] == run and item['name'] == name and not item['expired']
    assert item['workflow_run']['head_sha'] == producer['head_sha']
    path = Path(name + '.zip')
    with path.open('wb') as output:
        subprocess.run(['gh', 'api', api + f'artifacts/{artifact}/zip'], stdout=output, check=True)
    with path.open('rb') as data:
        digest = 'sha256:' + hashlib.file_digest(data, 'sha256').hexdigest()
    assert digest == item['digest']
    sources[name] = dict(run=run, artifact=artifact, digest=digest, head=producer['head_sha'])
    print(name, sources[name])
    return ZipFile(path)


with archive(52453198995, 18116497766, 'history-saved-union') as saved:
    union = json.loads(saved.read('union.json'))
    assert union['revision'] == revision and union['pin'] == pin
    rows = [row for row in union['unmatched'] if row['method'] == 'DescribeWorkflowExecution']
    assert len(rows) == 4

cases = []
with archive(52448770251, 18115517174, 'evals') as peers:
    assert sources['evals']['head'] == revision
    for side, label in [('go', 'baseline'), ('rust', 'rust_history')]:
        folder = 'history-peers/' + side + '/'
        report = json.loads(peers.read(label + '.json'))
        assert report['commit'] == revision and report['status'] == 'passed'
        assert [s['status'] for s in report['scenarios'] if s['name'] == 'queue_executors'] == ['passed']
        proof = json.loads(peers.read(folder + 'queue_executors/history-baseline/' + side + '/target.json'))
        assert proof['commit'] == revision and proof['go'] == pin and proof['listener']['address'] == '127.0.0.1:7234'
        assert proof['services']['history']['impl'] == side and proof['services']['frontend']['impl'] == 'go'
        calls = [json.loads(line) for line in peers.read(folder + 'calls.jsonl').splitlines()]
        window = [row for row in calls if row['scenario'] == 'queue_executors' and row['caller'] == 'frontend']
        deletes = [row for row in window if row['method'].endswith('/DeleteWorkflowExecution') and row['code'] == 'OK']
        missing = [row for row in window if row['method'].endswith('/DescribeWorkflowExecution') and row['code'] == 'Unknown']
        print(side, 'deletes', len(deletes), 'missing', len(missing), 'fields', sorted(missing[0]))
        assert len(missing) == len(deletes) == 2
        for call in missing:
            assert call['peer'] == '127.0.0.1:7234'
            match = re.fullmatch(r'workflow execution not found for workflow ID "([0-9a-f-]{36})" and run ID "([0-9a-f-]{36})"', call['message'])
            workflow, run = match.groups()
            assert sum(row['lane'] == side + '_only' and all(row[key] == call[key] for key in ('scenario', 'caller', 'code', 'message')) for row in rows) == 1
            cases.append(dict(side=side, workflow=workflow, run=run, observation=call, logs=[]))
    assert len({case['run'] for case in cases}) == len({case['workflow'] for case in cases}) == 4
    for filename in peers.namelist():
        if not filename.endswith('.log'):
            continue
        with peers.open(filename) as log:
            for number, line in enumerate(log, 1):
                for case in cases:
                    if case['workflow'].encode() not in line and case['run'].encode() not in line:
                        continue
                    markers = sorted(set(re.findall(r'(?i)delete|terminat\w*|complet\w*|closed|running|signal\w*|not.?found', line.decode(errors='replace'))))
                    hit = dict(file=filename, line=number, workflow=case['workflow'].encode() in line,
                               run=case['run'].encode() in line, markers=markers)
                    case['logs'].append(hit)
    for case in cases:
        print(case['side'], case['workflow'], case['run'], 'log hits', len(case['logs']), case['logs'][:10])
Path('describe-retained.json').write_text(json.dumps(dict(sources=sources, cases=cases), indent=2) + '\n')
