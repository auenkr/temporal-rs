"""Validate one isolated producer run. Never modify or pool strict inventories."""
import ast
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import zipfile


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def api(path):
    return subprocess.check_output(['gh', 'api', 'repos/{owner}/{repo}/actions/' + path])


def fetch():
    run = json.loads(api(f'runs/{run_id}'))
    require(str(run['id']) == run_id and run['repository']['full_name'] == os.environ['GITHUB_REPOSITORY']
            and run['head_sha'] == revision and run['run_attempt'] == 1
            and run['path'] == '.github/workflows/' + workflows[family]
            and run['conclusion'] == 'success', 'producer identity or attempt')
    listing = json.loads(api(f'runs/{run_id}/attempts/1/jobs?per_page=100'))
    require(len(listing['jobs']) == listing['total_count'], 'incomplete job listing')
    jobs = [job for job in listing['jobs'] if not (
        family == 'stream' and job['conclusion'] == 'skipped' and job['name'].endswith('bootstrap-pair'))]
    print('producer jobs', [(job['name'], job['conclusion']) for job in jobs])
    require(len(jobs) == {'stream': 3, 'nexus': 1, 'state': 1}.get(family, 4)
            and all(job['conclusion'] == 'success' and job['head_sha'] == revision
                    and str(job['run_id']) == run_id for job in jobs), 'producer jobs')
    if family == 'nexus':
        require(jobs[0]['name'] == 'combined', 'Nexus producer')
    if family == 'state':
        require(jobs[0]['name'] == 'paired', 'state producer')
    listing = json.loads(api(f'runs/{run_id}/artifacts?per_page=100'))
    require(len(listing['artifacts']) == listing['total_count'], 'incomplete listing')
    files, provenance = {}, {}
    for item in listing['artifacts']:
        name = item['name']
        if name not in required:
            continue
        require(name not in provenance and not item['expired'] and 0 < item['size_in_bytes'] <= 50_000_000,
                ('duplicate, expired or oversized', name))
        if family == 'nexus':
            require(str(item['id']) == str(target['artifact']), 'Nexus artifact')
        provenance[name] = dict(id=item['id'], paths=sorted(required[name]))
        archive = api(f"artifacts/{item['id']}/zip")
        require(len(archive) <= 50_000_000, name)
        if family == 'state':
            require(str(item['id']) == str(target['artifact']) and str(item['workflow_run']['id']) == run_id
                    and item['workflow_run']['head_sha'] == revision, 'state artifact')
            require(item['digest'] == 'sha256:' + hashlib.sha256(archive).hexdigest(), 'state archive digest')
            provenance[name]['digest'] = item['digest']
        with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
            for entry in bundle.infolist():
                if entry.filename not in required[name]:
                    continue
                key = (name, entry.filename)
                require(key not in files and 0 < entry.file_size < 5_000_000, key)
                text = bundle.read(entry).decode()
                if entry.filename.endswith(('.log', '.txt', '.trace')):
                    files[key] = text
                elif entry.filename.endswith('.jsonl'):
                    files[key] = [json.loads(line) for line in text.splitlines()]
                else:
                    files[key] = json.loads(text)
    return files, provenance, {job['id']: job['name'] for job in jobs}


def listener(proof, side, port, grouped=False):
    require(proof['commit'] == revision and proof['go'] == pin, 'revision')
    require(proof['listener']['address'] == f'127.0.0.1:{port}' and int(proof['listener']['inode']) > 0,
            'listener')
    services = proof['services']
    require(set(services) == {'frontend', 'worker', 'matching', 'history'}, 'roles')
    for role, service in services.items():
        impl = side if role == 'history' else 'go'
        require(service['pid'] > 0 and service['impl'] == impl
                and Path(service['executable']).name == binaries[impl], role)
    pids = {role: service['pid'] for role, service in services.items()}
    if grouped:
        require(pids['worker'] == pids['matching'], 'combined peers')
        if port == 8234 and side == 'go':
            require(pids['history'] == pids['worker'], 'combined standby')
            del pids['history']
        del pids['matching']
    require(len(set(pids.values())) == len(pids), 'unexpected shared process')


def calls(rows, method, port, codes):
    require(method in methods and [row['code'] for row in rows] == codes, 'ordered calls')
    for row in rows:
        require(row['method'] == prefix + method and row['peer'] == f'127.0.0.1:{port}'
                and isinstance(row['message'], str) and (row['code'] == 'OK') == (row['message'] == ''), method)


def replication(files):
    report = files[replication_key]
    require(report['revision'] == revision and report['pin'] == pin, 'revision')
    require(report['run'] == run_id and set(report['methods']) == set(expected_codes), 'replication source')
    for method, codes in expected_codes.items():
        pair = report['methods'][method]
        for side in sides:
            listener(pair[side]['proof'], side, 7234, method == 'ReapplyEvents')
            calls(pair[side]['calls'], method, 7234, codes)
        indices = [index for index, code in enumerate(codes) if code == 'OK']
        require(pair['paired_ok_indices'] == indices and all(
            pair['go']['calls'][index] == pair['rust']['calls'][index] for index in indices), 'paired rows')
    return report['methods']


def state(files):
    method = 'ReplicateWorkflowState'
    scenario = 'history_replicate_state'
    report = files[state_name, 'state-evidence.json']
    require(report.get('revision') == revision and report.get('go') == pin, 'revision')
    require(report.get('run') == run_id and report.get('attempt') == '1', 'state run')
    require(set(report['calls']) == set(sides), 'state sides')
    pair = {}
    for side in sides:
        proof = files[state_name, state_target.format(side)]
        listener(proof, side, 7234)
        summary = files[state_name, side + '.json']
        require(summary['commit'] == revision and summary['label'] == side and summary['services'] == proof['services'],
                'state manifest')
        result, = summary['scenarios']
        require(summary['status'] == result['status'] == 'passed' and result['name'] == scenario
                and len(result['latencies_ms']) == 1, 'state scenario')
        trace = files[state_name, f'state-{side}.trace']
        brackets = re.findall(r'^(before|after) (\{.*\})$', trace, re.M)
        require([phase for phase, _ in brackets] == ['before', 'after']
                and all(ast.literal_eval(raw) == proof for _, raw in brackets), 'state brackets')
        rows = [json.loads(line) for line in trace.splitlines() if line.startswith('{')]
        rows = [row for row in rows if row.get('method') == prefix + method]
        calls(rows, method, 7234, expected_codes[method])
        require(rows == report['calls'][side], 'state trace')
        snapshots = re.findall(r'^persisted queue=replicated-closed-queue transitions=\[transition_count:(\d+)\] next=(\d+)$', trace, re.M)
        require(len(snapshots) == 2 and snapshots[0] == snapshots[1] and snapshots[0][1] == '10', 'state snapshots')
        count = int(snapshots[0][0])
        stale = (f'apply snapshot encountered stale snapshot. local transition history: [transition_count:{count}], '
                 f'source transition history: [transition_count:{count - 1}]')
        require(count > 0 and [row['message'] for row in rows[-2:]] == [stale, stale], 'state stale')
        pair[side] = dict(proof=proof, calls=rows, snapshots=snapshots)
    require(pair['go']['calls'][:12] == pair['rust']['calls'][:12], 'state paired rows')
    return {method: dict(scenario=scenario, paired_ok_indices=[7, 9, 10, 11], **pair)}


def imports(files):
    evidence = {}
    for method, (port, count) in import_methods.items():
        evidence[method] = {}
        for first in sides:
            pair = {}
            for second in sides:
                name = f'history-import-{first}-{second}'
                folder = f'global-direct/{method}/'
                proof = files[name, folder + 'target.json']
                listener(proof, second, port, port == 8234)
                rows = files[name, folder + 'calls.jsonl']
                calls(rows, method, port, ['OK'] * count)
                pair[second] = dict(proof=proof, calls=rows)
            require(pair['go']['calls'] == pair['rust']['calls'], 'fixed FIRST pair')
            evidence[method][first] = dict(second=pair, paired_ok_indices=list(range(count)))
    return evidence


def stream(files):
    report = files[stream_key]
    method = 'StreamWorkflowReplicationMessages'
    require(set(report) == set(sides) and method in methods, 'stream pair')
    for side, mode in [('go', 'go'), ('rust', 'sender')]:
        trace = report[side]
        require(trace['identity'] == dict(GITHUB_SHA=revision, GITHUB_RUN_ID=run_id,
                                          GITHUB_RUN_ATTEMPT='1', go=pin), 'revision')
        name = 'stream-evidence-native-' + mode
        require(trace == files[name, 'trace.json'] and trace['mode'] == mode
                and trace['active'] == files[name, 'before.json'], 'stream capture')
        for role, port, impl in [('active', 7234, side), ('standby', 8234, 'go')]:
            owner = trace[role]
            roles = ['worker', 'matching', 'history'] if impl == 'go' else ['history']
            require(owner['port'] == port and owner['binary'] == binaries[impl] and owner['pid'] > 0
                    and owner['inode'] > 0 and owner['services'] == roles, role)
        require(trace['method'] == prefix + method and trace['peer'] == '127.0.0.1:7234'
                and trace['reader'] == 8589934593 and trace['events'] == 2
                and all(trace[key] for key in ('namespace', 'workflow', 'run')), 'stream identity')
        for left, right in [('first', 'replay'), ('source', 'delivered')]:
            require(re.fullmatch('[0-9a-f]{64}', trace[left]) and trace[left] == trace[right], left)
        initial, replay, final = trace['epochs']
        start, unchanged, cursor = trace['checkpoints']
        first_bound, replay_bound = trace['bounds']
        require(initial < replay <= final and 0 < start == unchanged <= trace['task'] < cursor
                and trace['task'] < min(first_bound, replay_bound), 'stream progress')
    return {method: report}


def nexus(files):
    require(files[nexus_name, 'revision.txt'].strip() == f'Run {run_id} attempt 1 revision {revision}', 'revision')
    evidence = {}
    for scenario, (method, negative) in nexus_methods.items():
        pair = {}
        for side in sides:
            folder = f'{scenario}/history-baseline/{side}/'
            proof = files[nexus_name, folder + 'target.json']
            listener(proof, side, 7234)
            summary = files[nexus_name, f'{scenario}/{side}.json']
            require(summary['commit'] == revision, 'revision')
            result, = summary['scenarios']
            require(summary['status'] == result['status'] == 'passed' and result['name'] == scenario
                    and len(result['latencies_ms']) == 1, 'Nexus scenario')
            log = files[nexus_name, f'{scenario}/{side}.log']
            owners = re.findall(r'^history takeover impl=(\w+) pid=(\d+) executable=(.+)$', log, re.M)
            require([owner[0] for owner in owners] == ['go', side, 'go', side], 'takeover sequence')
            history = proof['services']['history']
            require(owners[1] == (side, str(history['pid']), history['executable']), 'measured owner')
            verified = re.findall(r'^verified (\w+) and duplicate rejection after Go reload$', log, re.M)
            require(verified == ['succeeded', 'failed', 'canceled'], 'Go reload')
            rows = files[nexus_name, folder + 'calls.jsonl']
            calls(rows, method, 7234, [negative, 'NotFound', 'NotFound', 'OK', 'NotFound'] * 3)
            pair[side] = dict(proof=proof, calls=rows, takeovers=owners, verified=verified)
        require(pair['go']['calls'] == pair['rust']['calls'], 'Nexus paired rows')
        evidence[method] = dict(scenario=scenario, paired_ok_indices=[3, 8, 13], **pair)
    return evidence


def validate(files):
    require(set(files) == {(name, path) for name, paths in required.items() for path in paths}, 'incomplete')
    return {'replication': replication, 'import': imports, 'stream': stream, 'nexus': nexus, 'state': state}[family](files)


def reject(files, reason):
    try:
        validate(files)
    except ValueError as error:
        require(str(error) == reason, ('unexpected rejection', error))
        print('rejected', family, reason)
        return
    raise RuntimeError('accepted ' + reason)


require(os.environ.get('GITHUB_ACTIONS') == 'true', 'Actions only')
target = json.loads(os.environ['TARGET'])
family, revision, run_id = target['family'], target['revision'], str(target['run'])
workflows = {'replication': 'history-direct-replication.yml', 'import': 'history-import.yml',
             'state': 'history-replicate-state.yml',
             'nexus': 'history-nexus-window.yml',
             'stream': 'history-native-stream-evidence.yml'}
require(family in workflows and re.fullmatch('[0-9a-f]{40}', revision) and run_id.isdecimal(), target)
pin = '6f1263af4e13f70502187053004d4680d582e043'
for directory, expected in [('tested', revision), ('tested/go', pin)]:
    require(subprocess.check_output(['git', '-C', directory, 'rev-parse', 'HEAD'], text=True).strip() == expected,
            directory)
proto = Path('tested/go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
methods = re.findall(r'^\s*rpc (\w+)\(', proto, re.M)
require(len(methods) == len(set(methods)) == 79, 'History inventory')
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'
sides = ('go', 'rust')
binaries = {'go': 'temporal-server-go', 'rust': 'temporal-server'}
expected_codes = {'ReplicateWorkflowState': ['Internal'] * 3 + ['InvalidArgument', 'Internal', 'Internal']
                  + ['Aborted', 'OK'] * 2 + ['OK', 'OK', 'Aborted', 'Aborted'],
                  'ReapplyEvents': ['NotFound', 'OK', 'OK', 'OK']}
import_methods = {'ImportWorkflowExecution': (7234, 2), 'ReplicateEventsV2': (8234, 4)}
replication_key = ('history-replication-evidence', 'isolated-replication/calls.json')
stream_key = ('history-stream-evidence', 'stream-evidence.json')
nexus_name = 'history-nexus-window'
state_name = 'history-direct-state'
state_target = 'state/history_replicate_state/history-baseline/{}/target.json'
nexus_methods = {'nexus_completion': ('CompleteNexusOperation', 'InvalidArgument'),
                 'nexus_chasm': ('CompleteNexusOperationChasm', 'Unimplemented')}
required = {
    'state': {state_name: ['state-evidence.json'] + [path for side in sides for path in
                          (side + '.json', f'state-{side}.trace', state_target.format(side))]},
    'nexus': {nexus_name: ['revision.txt'] + [f'{scenario}/{path}' for scenario in nexus_methods
              for side in sides for path in (f'{side}.json', f'{side}.log',
                                             f'history-baseline/{side}/target.json',
                                             f'history-baseline/{side}/calls.jsonl')]},
    'replication': {replication_key[0]: [replication_key[1]]},
    'stream': {stream_key[0]: [stream_key[1]], 'stream-evidence-native-go': ['before.json', 'trace.json'],
               'stream-evidence-native-sender': ['before.json', 'trace.json']},
    'import': {f'history-import-{first}-{second}': [f'global-direct/{method}/{file}'
               for method in import_methods for file in ('target.json', 'calls.jsonl')]
               for first in sides for second in sides},
}[family]
files, artifacts, jobs = fetch()
result = validate(files)
print('accepted', family, revision, run_id, sorted(result))
incomplete = files.copy()
incomplete.popitem()
reject(incomplete, 'incomplete')
wrong = copy.deepcopy(files)
other = '0' * 40 if revision != '0' * 40 else '1' * 40
if family == 'state':
    key = (state_name, 'state-evidence.json')
    wrong[key]['revision'] = other
    for field, value, reason in [('go', other, 'revision'), ('run', '0', 'state run'), ('attempt', '2', 'state run')]:
        bad = copy.deepcopy(files)
        bad[key][field] = value
        reject(bad, reason)
    missing = copy.deepcopy(files)
    del missing[key]['attempt']
    reject(missing, 'state run')
    bad = copy.deepcopy(files)
    bad[state_name, state_target.format('rust')]['listener']['inode'] = '0'
    reject(bad, 'listener')
    bad = copy.deepcopy(files)
    bad[state_name, 'go.json']['services']['history']['pid'] += 1
    reject(bad, 'state manifest')
    bad = copy.deepcopy(files)
    bad[key]['calls']['rust'].pop(7)
    reject(bad, 'state trace')
    bad = copy.deepcopy(files)
    trace_key = (state_name, 'state-go.trace')
    bad[trace_key] = bad[trace_key].replace('before {', 'absent {', 1)
    reject(bad, 'state brackets')
    bad = copy.deepcopy(files)
    bad[trace_key] = bad[trace_key].replace('persisted queue=', 'missing queue=', 1)
    reject(bad, 'state snapshots')
    bad = copy.deepcopy(files)
    bad[trace_key] = bad[trace_key].replace(prefix + 'ReplicateWorkflowState', prefix + 'ReapplyEvents', 1)
    reject(bad, 'ordered calls')
elif family == 'nexus':
    wrong[nexus_name, 'nexus_completion/history-baseline/go/target.json']['commit'] = other
    bad_listener = copy.deepcopy(files)
    bad_listener[nexus_name, 'nexus_chasm/history-baseline/rust/target.json']['listener']['inode'] = '0'
    reject(bad_listener, 'listener')
    bad_owner = copy.deepcopy(files)
    bad_owner[nexus_name, 'nexus_completion/history-baseline/rust/target.json']['services']['history']['pid'] += 10000000
    reject(bad_owner, 'measured owner')
    bad_rows = copy.deepcopy(files)
    bad_rows[nexus_name, 'nexus_chasm/history-baseline/rust/calls.jsonl'][4]['message'] += ' changed'
    reject(bad_rows, 'Nexus paired rows')
    missing_ok = copy.deepcopy(files)
    missing_ok[nexus_name, 'nexus_completion/history-baseline/go/calls.jsonl'][3]['code'] = 'NotFound'
    reject(missing_ok, 'ordered calls')
elif family == 'replication':
    wrong[replication_key]['revision'] = other
elif family == 'stream':
    wrong[stream_key]['rust']['identity']['GITHUB_SHA'] = other
else:
    wrong['history-import-go-rust', 'global-direct/ImportWorkflowExecution/target.json']['commit'] = other
reject(wrong, 'revision')
report = dict(family=family, revision=revision, pin=pin, run=run_id, attempt=1, workflow=workflows[family],
              jobs=jobs, artifacts=artifacts, evidence=result,
              kind='native-delivery' if family == 'stream' else 'isolated-unary')
Path('supplement.json').write_text(json.dumps(report, indent=2) + '\n')
