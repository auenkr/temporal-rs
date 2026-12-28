"""Replay frozen classification and supplemental rejection traces independently."""
import csv
import io
import json
import os
import re
import subprocess
import zipfile


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def api(path):
    return subprocess.check_output(['gh', 'api', 'repos/{owner}/{repo}/actions/' + path])


pin = '6f1263af4e13f70502187053004d4680d582e043'


def inputs(revision, *ids):
    if not any((revision, *ids)):
        return ('04467fbd5665f69ae740c43f29a7543a1bc8bb6a', 52189118720, 18008016384,
                '7182decea6a1bf31b46eda49b8f5e2fdf479bd00', 52195104232, 18010820711)
    require(re.fullmatch('[0-9a-f]{40}', revision), 'full consolidated SHA required')
    require(all(re.fullmatch('[1-9][0-9]*', value) for value in ids), 'all four IDs required')
    strict_run, strict_artifact, swap_run, swap_artifact = map(int, ids)
    require(strict_run != swap_run and strict_artifact != swap_artifact, 'distinct sources required')
    return revision, strict_run, strict_artifact, revision, swap_run, swap_artifact


def provenance(source, meta, run, artifact, name, workflow, revision):
    require(source['id'] == run and source['conclusion'] == 'success', 'unsuccessful or wrong run')
    require(source['path'] == '.github/workflows/' + workflow, 'unexpected workflow')
    require(source['head_sha'] == revision, 'unexpected producer revision')
    require(meta['id'] == artifact and meta['workflow_run']['id'] == run, 'wrong artifact binding')
    require(meta['name'] == name and not meta['expired'], 'wrong or expired artifact')


def retained(run, artifact, name, workflow, files, revision):
    source = json.loads(api(f'runs/{run}'))
    meta = json.loads(api(f'artifacts/{artifact}'))
    provenance(source, meta, run, artifact, name, workflow, revision)
    for wrong_source, wrong_meta in [
        (dict(source, head_sha='invalid'), meta), (dict(source, conclusion='failure'), meta),
        (dict(source, path='wrong.yml'), meta), (source, dict(meta, workflow_run={'id': 0})),
        (source, dict(meta, name='wrong')), (source, dict(meta, expired=True)),
    ]:
        reject(provenance, wrong_source, wrong_meta, run, artifact, name, workflow, revision)
    require(meta['size_in_bytes'] < 50_000_000, 'oversized archive')
    print('source', run, artifact, source['head_sha'])
    with zipfile.ZipFile(io.BytesIO(api(f'artifacts/{artifact}/zip'))) as archive:
        for path in files:
            require(archive.namelist().count(path) == 1 and archive.getinfo(path).file_size < 5_000_000, path)
        return [archive.read(path).decode() for path in files]


cancel = 'CancelNexusOperation'
invoke = 'InvokeStateMachineMethod'
cases = [
    (cancel, 'missing-service', 'handler error (NOT_FOUND): service "MissingService" not found'),
    (cancel, 'missing-operation', 'handler error (NOT_FOUND): operation "MissingOperation" not found'),
    (cancel, 'sync-cancel', 'handler error (NOT_IMPLEMENTED): not implemented'),
    *[(invoke, 'method-' + name, f'executor for remote method {name}: not registered')
      for name in ('Complete', '', 'missing.method')],
]


def classification(method, row, outcome):
    require(row['outcome'] == outcome == 'rejection-only', method + ' classification')
    require(not any(row[key] for key in ('ok', 'go_only', 'rust_only')), method + ' non-error evidence')
    expected = sorted(('Unknown', message) for rpc, _, message in cases if rpc == method)
    observed = sorted((item['code'], item['message']) for item in row['error']
                      if item['test'] == 'history_handoff' and item['caller'] == 'direct')
    require(observed == expected, method + ' default HANDOFF errors')


def rpc_record(method, code='OK', message=''):
    return dict(method='/temporal.server.api.historyservice.v1.HistoryService/' + method,
                peer='127.0.0.1:7234', code=code, message=message)


def expected_trace(side):
    for phase, owner in enumerate((side, 'go', side)):
        yield rpc_record('DescribeMutableState')
        for method, label, message in cases:
            yield rpc_record(method, 'Unknown', message)
            yield rpc_record('DescribeMutableState')
            yield f'rejection effects {label} queues=unchanged visibility=unchanged'
            yield f'rejection {label} Unknown details=0 nilReply=true mutable=unchanged sql=unchanged'
        yield 'rejection effects seed=observed delayed=unchanged'
        yield f'rejection phase={phase} owner={owner} cases=6'


def trace_rows(text):
    for line in text.splitlines():
        if line.startswith('rejection '):
            yield line
        elif line.startswith('{') and 'historyservice.v1.HistoryService/' in line:
            yield json.loads(line)


def validate_trace(side, rows):
    expected = list(expected_trace(side))
    require(len(rows) == len(expected), f'{side} records {len(rows)} expected {len(expected)}')
    for index, (actual, want) in enumerate(zip(rows, expected)):
        require(actual == want, f'{side} record {index}: {actual} expected {want}')


def reject(check, *args):
    try:
        check(*args)
    except ValueError:
        return 1
    raise RuntimeError(f'{check.__name__} accepted mutated evidence')


require(os.environ.get('GITHUB_ACTIONS') == 'true', 'Actions only')
fields = ('REPLAY_REVISION', 'STRICT_RUN', 'STRICT_ARTIFACT', 'SWAP_RUN', 'SWAP_ARTIFACT')
revision, strict_run, strict_artifact, swap_revision, swap_run, swap_artifact = inputs(
    *(os.environ.get(field, '') for field in fields))
sample = (revision, '1', '2', '3', '4')
require(inputs(*sample) == (revision, 1, 2, revision, 3, 4), 'explicit inputs')
for index in range(len(sample)):
    reject(inputs, *sample[:index], '', *sample[index + 1:])
reject(inputs, revision[:9], *sample[1:])
reject(inputs, revision, '1', '2', '1', '4')
reject(inputs, revision, '1', '2', '3', '2')
for head in sorted({revision, swap_revision}):
    tree = json.loads(subprocess.check_output(['gh', 'api', 'repos/{owner}/{repo}/git/trees/' + head]))
    require(not tree['truncated'] and any(entry['path'] == 'go' and entry['mode'] == '160000' and
                                          entry['sha'] == pin for entry in tree['tree']), 'unexpected Go gitlink')
raw, table = retained(strict_run, strict_artifact, 'history-rpc-evidence', 'history-rpc-evidence.yml',
                      ['evidence.json', 'methods.tsv'], revision)
report = json.loads(raw)
require(report['revision'] == revision and report['go'] == pin,
        'unexpected tested revision or Go pin')
windows = {item['test'] for row in report['methods'].values() for lane in ('ok', 'error', 'go_only', 'rust_only')
           for item in row[lane]}
require(windows == {'history_handoff', 'history_handoff:legacy_dlq', 'history_sync', 'all'}, 'missing strict windows')
inventory = list(csv.DictReader(io.StringIO(table), delimiter='\t'))
for method in (cancel, invoke):
    row = report['methods'][method]
    outcome, = [item['outcome'] for item in inventory if item['method'] == method]
    classification(method, row, outcome)
    rejected = 0
    for changed in ('success', 'unmatched', 'unobserved'):
        rejected += reject(classification, method, dict(row, outcome=changed), outcome)
        rejected += reject(classification, method, row, changed)
    rejected += reject(classification, method, dict(row, ok=[{'code': 'OK'}]), outcome)
    for index, item in enumerate(row['error']):
        if item['test'] == 'history_handoff':
            remaining = row['error'][:index] + row['error'][index + 1:]
            rejected += reject(classification, method, dict(row, error=remaining), outcome)
    require(rejected == 10, method)
    print(method, 'rejection-only mutations rejected', rejected)

traces = retained(swap_run, swap_artifact, 'history_rejection_swap', 'history-rejection-swap.yml',
                  ['go.trace', 'rust.trace'], swap_revision)
print('Rejected 8 invalid input sets and 12 mutated provenance records')
for side, text in zip(('go', 'rust'), traces):
    rows = list(trace_rows(text))
    validate_trace(side, rows)
    rejected = 0
    for index, item in enumerate(rows):
        rejected += reject(validate_trace, side, rows[:index] + rows[index + 1:])
        if isinstance(item, dict) and item['code'] == 'Unknown':
            changed = dict(item, code='OK', message='')
        elif isinstance(item, str) and 'details=0' in item:
            changed = item.replace('details=0', 'details=1')
        else:
            continue
        rejected += reject(validate_trace, side, rows[:index] + [changed] + rows[index + 1:])
    shifted = rows.copy()
    shifted.insert(1, shifted.pop(28))
    rejected += reject(validate_trace, side, shifted)
    require(rejected == 118, side)
    print(side, 'three phases intact, mutations rejected', rejected)
