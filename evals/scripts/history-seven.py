"""Join seven supplemental methods from one Actions run, outside strict inventory."""
import copy
import json
import os
from pathlib import Path
import re


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


revision = os.environ['GITHUB_SHA']
run_id = os.environ['GITHUB_RUN_ID']
attempt = os.environ['GITHUB_RUN_ATTEMPT']
pin = '6f1263af4e13f70502187053004d4680d582e043'
proto = Path('go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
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
nexus_methods = {'nexus_completion': ('CompleteNexusOperation', 'InvalidArgument'),
                 'nexus_chasm': ('CompleteNexusOperationChasm', 'Unimplemented')}
expected = set(expected_codes) | set(import_methods) | {v[0] for v in nexus_methods.values()} | {'StreamWorkflowReplicationMessages'}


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
                if port == 8234:
                    history = proof['services']['history']
                    trace = (f'ReplicateEventsV2 OK standby={second} peer=127.0.0.1:8234 '
                             f'pid={history["pid"]} binary={history["executable"]}')
                    state = f'{first} retries -> {second} passive retained original events'
                    records = [re.sub(r'^\s*import_test\.go:\d+: ', '', line)
                               for line in files[name, 'import.log'].splitlines()
                               if 'ReplicateEventsV2 OK standby=' in line or 'passive retained original events' in line
                               or line.startswith(('--- PASS:', '--- FAIL:'))]
                    require(records[:6] == [trace] * 5 + [state] and len(records) == 7
                            and records[-1].startswith('--- PASS: TestHistoryImport ('), 'standby transcript')
                    print('matched standby transcript', name, trace)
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
                                          GITHUB_RUN_ATTEMPT=attempt, go=pin), 'revision')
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
    require(files[nexus_name, 'revision.txt'].strip() == f'Run {run_id} attempt {attempt} revision {revision}', 'revision')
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



def verify(files):
    paired = {**replication(files), **imports(files), **stream(files), **nexus(files)}
    require(set(paired) == expected and len(paired) == 7, 'incomplete supplemental evidence')
    return paired


files = {}
for name in [nexus_name, *(f'history-import-{a}-{b}' for a in sides for b in sides),
             'stream-evidence-native-go', 'stream-evidence-native-sender']:
    folder = Path('captures') / name
    for path in folder.rglob('*'):
        if not path.is_file():
            continue
        key = name, path.relative_to(folder).as_posix()
        if path.suffix == '.json':
            files[key] = json.loads(path.read_text())
        elif path.suffix == '.jsonl':
            files[key] = [json.loads(row) for row in path.read_text().splitlines()]
        elif path.suffix in ('.log', '.txt'):
            files[key] = path.read_text()
files[replication_key] = json.loads(Path('evidence/isolated-replication/calls.json').read_text())
files[stream_key] = json.loads(Path('stream-evidence.json').read_text())
paired = verify(files)
for control in ('revision', 'incomplete', 'peer'):
    bad = copy.deepcopy(files)
    if control == 'revision':
        bad[replication_key]['revision'] = '0' * 40
    elif control == 'incomplete':
        bad[nexus_name, 'nexus_chasm/history-baseline/rust/calls.jsonl'].pop()
    else:
        bad['history-import-go-rust', 'global-direct/ReplicateEventsV2/calls.jsonl'][0]['peer'] = '127.0.0.1:7234'
    try:
        verify(bad)
    except ValueError as error:
        require(str(error) == {'revision': 'revision', 'incomplete': 'ordered calls',
                               'peer': 'ReplicateEventsV2'}[control], error)
        print('Rejected', control, error)
    else:
        raise RuntimeError(f'accepted {control} control')
Path('evidence/seven.json').write_text(json.dumps(dict(revision=revision, pin=pin, run=run_id,
    attempt=attempt, scope='supplemental only', methods=paired), indent=2) + '\n')
print('Supplemental paired methods', revision, sorted(paired))
