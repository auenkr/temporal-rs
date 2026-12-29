"""Bind direct handoff calls to the actual History listener and pinned API."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

out = Path(os.environ['RESULTS']) / 'history-baseline'
config = os.environ.get('LEGACY_DLQ_CONFIG')
if config:
    out = Path(os.environ['RESULTS']) / 'history-dlq'
pin = subprocess.check_output(['git', '-C', '../go', 'rev-parse', 'HEAD'], text=True).strip()
if pin != '6f1263af4e13f70502187053004d4680d582e043':
    raise RuntimeError(pin)


def identity(side, pids, replacement=None):
    if set(pids) != {'frontend', 'matching', 'history', 'worker'}:
        raise RuntimeError(pids)
    proof = {'commit': os.environ['GITHUB_SHA'], 'go': pin, 'services': {}}
    child_pair = os.getenv('CHILD_MATCHING_PAIR') == 'true' and os.getenv('EVALS_SCENARIO') == 'history_peer_sidecars'
    for service, pid in pids.items():
        proc = Path('/proc') / str(pid)
        exe = (proc / 'exe').resolve(strict=True)
        impl = side if service == 'history' else 'go'
        if child_pair and service == 'matching':
            impl = replacement or os.getenv('MATCHING_IMPL', 'go')
        args = (proc / 'cmdline').read_bytes().split(b'\0')[1:]
        prefix = [b'--config-file', config.encode()] if config else []
        if not exe.samefile(os.environ[impl.upper() + '_SERVER']) or args != prefix + [
                b'--allow-no-auth', b'start', b'--service', service.encode(), b'']:
            raise RuntimeError((service, pid, exe, args))
        proof['services'][service] = dict(pid=pid, executable=str(exe), impl=impl)
    proof['listener'] = listener(pids['history'])
    if child_pair:
        proof['matching_listener'] = listener(pids['matching'], 7235)
    return proof


def listener(pid, port=7234):
    proc = Path('/proc') / str(pid)
    listeners = []
    for table in ('tcp', 'tcp6'):
        for line in (proc / 'net' / table).read_text().splitlines()[1:]:
            fields = line.split()
            if fields[3] == '0A' and int(fields[1].split(':')[1], 16) == port:
                listeners.append(fields[9])
    links = set()
    for fd in (proc / 'fd').iterdir():
        try:
            links.add(os.readlink(fd))
        except FileNotFoundError:
            pass
    if len(listeners) != 1 or f'socket:[{listeners[0]}]' not in links:
        raise RuntimeError(listeners)
    return dict(address=f'127.0.0.1:{port}', inode=listeners[0])


def reapply_identity(mode, path, frontend, history, peers):
    if mode not in ('go', 'sender') or len({frontend, history, peers}) != 3:
        raise RuntimeError((mode, frontend, history, peers))
    proof = dict(commit=os.environ['GITHUB_SHA'], go=pin, services={}, listener=listener(history))
    for pid, roles in [(frontend, ['frontend']), (history, ['history']), (peers, ['worker', 'matching'])]:
        proc = Path('/proc') / pid
        exe = (proc / 'exe').resolve(strict=True)
        impl = 'rust' if pid == history and mode == 'sender' else 'go'
        args = ['--config-file', path, '--allow-no-auth', 'start']
        for role in roles:
            args.extend(['--service', role])
            proof['services'][role] = dict(pid=int(pid), executable=str(exe), impl=impl)
        if not exe.samefile(os.environ[impl.upper() + '_SERVER']) or (proc / 'cmdline').read_text().split('\0')[1:] != args + ['']:
            raise RuntimeError((pid, exe, args))
    return proof


def remote_registry():
    registry = 'service/history/hsm/registry.go'
    hits = subprocess.check_output([
        'git', '-C', '../go', 'grep', '-wE', 'RegisterRemoteMethod|remoteExecutors',
        pin, '--', '*.go',
    ], text=True).splitlines()
    references = []
    for hit in hits:
        _, path, line = hit.split(':', 2)
        if not line.strip().startswith('//'):
            references.append((path, line.strip()))
    expected = [
        'remoteExecutors map[string]remoteMethodDefinition',
        'remoteExecutors:    make(map[string]remoteMethodDefinition),',
        'func RegisterRemoteMethod(r *Registry, method RemoteMethod, executor RemoteExecutor) error {',
        'if existing, ok := r.remoteExecutors[methodName]; ok {',
        'r.remoteExecutors[methodName] = remoteMethodDefinition{',
        'defn, ok := r.remoteExecutors[methodName]',
    ]
    if references != [(registry, line) for line in expected]:
        raise RuntimeError(('reassess InvokeStateMachineMethod success coverage', references))
    print(f'{pin}: no RegisterRemoteMethod callers; InvokeStateMachineMethod rejection-only')


def report():
    remote_registry()
    api = Path('../go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
    methods = re.findall(r'^\s*rpc (\w+)\(', api, re.M)
    handler = Path('../rust/crates/temporal-history/src/handler.rs').read_text().split('impl history_service_server::HistoryService for HistoryHandler {')[1]
    explicit = re.findall(r'async fn (\w+)\(|^    (\w+) \w+Request \w+Response ', handler, re.M)
    overrides = {(a or b).replace('_', '') for a, b in explicit}
    if len(set(methods)) != 79 or not overrides <= {m.lower() for m in methods}:
        raise RuntimeError('review pinned History service or handler expansion')
    nexus_window = not config and os.getenv('EVALS_SCENARIO') == 'history_handoff'
    missing = [('Unknown', 'handler error (NOT_FOUND): service "MissingService" not found'),
               ('Unknown', 'handler error (NOT_FOUND): operation "MissingOperation" not found')]
    nexus_expected = {
        'StartNexusOperation': missing + [('OK', ''), ('OK', '')],
        'CancelNexusOperation': missing + [('Unknown', 'handler error (NOT_IMPLEMENTED): not implemented')],
    }
    calls = {}
    health = {}
    for side in ('go', 'rust'):
        rows = [json.loads(line) for line in (out / side / 'calls.jsonl').read_text().splitlines()]
        state = rows.pop()
        if state['range_after'] <= state['range_before'] or state['next'] != 6:
            raise RuntimeError(state)
        calls[side] = {}
        nexus_calls = {m: [] for m in nexus_expected}
        for row in rows:
            if 'health' in row:
                detail = row['health']
                for check in detail['checks']:
                    check.pop('value', None)  # measured on independent processes
                health[side] = detail
                continue
            method = row['method'].removeprefix('/temporal.server.api.historyservice.v1.HistoryService/')
            if method not in methods or row['peer'] != '127.0.0.1:7234':
                raise RuntimeError(row)
            calls[side].setdefault(method, set()).add((row['code'], row['message']))
            if method in nexus_calls:
                nexus_calls[method].append((row['code'], row['message']))
        if nexus_window and nexus_calls != nexus_expected:
            raise RuntimeError((side, nexus_calls))
    if len(health) != 2 or health['go'] != health['rust']:
        raise RuntimeError(health)
    print('Paired History health', health['go'])
    lines = ['method\trust_handler\tpaired_outcome\tgo\trust']
    for m in methods:
        go, rust = [sorted(calls[s].get(m, set())) for s in ('go', 'rust')]
        dispatch = 'override' if m.lower() in overrides else 'default'
        if not config and m in ('RebuildMutableState', 'GenerateLastHistoryReplicationTasks', 'SyncWorkflowState') and (dispatch != 'override' or go != rust or ('OK', '') not in go or len(go) != 3 or sum(code == 'InvalidArgument' for code, _ in go) != 2):
            raise RuntimeError((m, dispatch, go, rust))
        if m == 'DeepHealthCheck' and (dispatch != 'override' or go != [('OK', '')] or rust != go):
            raise RuntimeError((m, dispatch, go, rust))
        if nexus_window and m in nexus_expected:
            if dispatch != 'override' or go != rust or go != sorted(set(nexus_expected[m])):
                raise RuntimeError((m, dispatch, go, rust))
            outcome = 'exact-rejections-only' if m == 'CancelNexusOperation' else 'success+exact-error'
        elif not go and not rust:
            outcome = 'unobserved'
        elif m in ('GetDLQReplicationMessages', 'GetReplicationMessages') and go == rust == [('Unavailable', 'The cluster has global namespace disabled. The operation is not supported.')]:
            outcome = 'disabled-exact-error'
        elif m == 'SyncActivity' and go == rust == [('Unavailable', 'The cluster has global namespace disabled. The operation is not supported.')] and os.getenv('EVALS_SCENARIO') == 'history_handoff':
            outcome = 'disabled-exact-error'
        elif m == 'InvokeStateMachineMethod' and dispatch == 'override' and go == rust and len(go) == 3 and all(code == 'Unknown' for code, _ in go):
            outcome = 'exact-rejections-only'
        elif go == rust and ('OK', '') in go:
            outcome = 'success' if len(go) == 1 else 'success+exact-error'
        else:
            raise RuntimeError((m, go, rust))
        lines.append('\t'.join([m, dispatch, outcome, json.dumps(go), json.dumps(rust)]))
    (out / 'inventory.tsv').write_text('\n'.join(lines) + '\n')
    print('\n'.join(lines))
    print(len(overrides), 'overrides;', len(calls['go']), 'direct methods')


if sys.argv[1] == 'remote-registry':
    remote_registry()
elif sys.argv[1] == 'report':
    report()
elif sys.argv[1] in ('reapply-before', 'reapply-after'):
    target = Path(os.environ['RESULTS']) / 'reapply-target.json'
    proof = reapply_identity(*sys.argv[2:])
    if sys.argv[1] == 'reapply-before':
        target.write_text(json.dumps(proof, indent=2))
    elif proof != json.loads(target.read_text()):
        raise RuntimeError('active ReapplyEvents listener changed')
else:
    phase, side, raw = sys.argv[1:]
    target = out / side / 'target.json'
    replacement = None
    if os.getenv('CHILD_MATCHING_SWAP') == 'true' and phase in ('replacement', 'after'):
        original = json.loads(target.read_text())
        old = original['services']['matching']
        replacement = {'go': 'rust', 'rust': 'go'}[old['impl']]
        target = out / side / 'replacement.json'
    proof = identity(side, json.loads(raw), replacement)
    if phase == 'before':
        target.write_text(json.dumps(proof, indent=2))
    elif phase == 'replacement' and replacement:
        assert proof['services']['matching']['pid'] != old['pid']
        assert proof['matching_listener']['inode'] != original['matching_listener']['inode']
        assert proof['listener'] == original['listener']
        for service in ('history', 'frontend', 'worker'):
            assert proof['services'][service] == original['services'][service]
        target.write_text(json.dumps(proof, indent=2))
    elif proof != json.loads(target.read_text()):
        raise RuntimeError('service identity changed during direct trace')
    print(phase, proof)
