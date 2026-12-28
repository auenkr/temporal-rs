"""Pair the isolated NDC and active reapply windows, never the Go successor."""
import json
import os
from pathlib import Path
import re
import subprocess


def require(condition, context):
    if not condition:
        raise RuntimeError(context)


revision = os.environ['GITHUB_SHA']
pin = '6f1263af4e13f70502187053004d4680d582e043'
for path, expected in [('.', revision), ('go', pin)]:
    require(subprocess.check_output(['git', '-C', path, 'rev-parse', 'HEAD'], text=True).strip() == expected, path)
api = Path('go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
methods = re.findall(r'^\s*rpc (\w+)\(', api, re.M)
require(len(methods) == len(set(methods)) == 79, methods)
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
expected_codes = {
    'ReplicateWorkflowState': ['Internal'] * 3 + ['InvalidArgument', 'Internal', 'Internal']
                              + ['Aborted', 'OK'] * 2 + ['OK', 'OK', 'Aborted', 'Aborted'],
    'ReapplyEvents': ['NotFound', 'OK', 'OK', 'OK'],
}
output = Path('evidence/isolated-replication')
output.mkdir(parents=True)
reports = {}
for method, codes in expected_codes.items():
    require(method in methods, method)
    reports[method] = {}
    for side in ('go', 'rust'):
        if method == 'ReplicateWorkflowState':
            folder = Path('captures/history-direct-state')
            trace = folder / f'state-{side}.trace'
            target = folder / 'state/history_replicate_state/history-baseline' / side / 'target.json'
        else:
            folder = Path('captures') / f'history-direct-reapply-{side}'
            trace = folder / 'reapply.trace'
            target = folder / 'reapply-target.json'
        proof = json.loads(target.read_text())
        require(proof['commit'] == revision and proof['go'] == pin, proof)
        require(proof['listener']['address'] == '127.0.0.1:7234' and int(proof['listener']['inode']) > 0, proof)
        services = proof['services']
        require(set(services) == {'history', 'frontend', 'matching', 'worker'}, proof)
        for role, service in services.items():
            require(service['impl'] == (side if role == 'history' else 'go') and service['pid'] > 0, service)
        rows = []
        for line in trace.read_text().splitlines():
            if not line.startswith('{'):
                continue
            row = json.loads(line)
            if row.get('method') != prefix + method:
                continue
            require(row['peer'] == proof['listener']['address'], row)
            require((row['code'] == 'OK') == (row['message'] == ''), row)
            rows.append(row)
        require([row['code'] for row in rows] == codes, (method, side, rows))
        reports[method][side] = dict(proof=proof, calls=rows)
    paired = [index for index, code in enumerate(codes) if code == 'OK']
    for index in paired:
        require(reports[method]['go']['calls'][index] == reports[method]['rust']['calls'][index], method)
    print(revision, method, 'paired OK', len(paired))
    reports[method]['paired_ok_indices'] = paired
(output / 'calls.json').write_text(json.dumps(dict(revision=revision, run=os.environ['GITHUB_RUN_ID'],
                                                   pin=pin, methods=reports), indent=2) + '\n')
