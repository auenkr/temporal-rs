"""Capture live History listeners and pair native stream evidence, not unary calls."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def listener(pid, port, implementation):
    proc = Path('/proc') / pid
    binary = Path(os.environ[implementation.upper() + '_SERVER'])
    require((proc / 'exe').samefile(binary), binary)
    args = (proc / 'cmdline').read_bytes().decode().rstrip('\0').split('\0')
    services = [args[index + 1] for index, arg in enumerate(args) if arg == '--service']
    require('history' in services, services)
    sockets = []
    for table in ('tcp', 'tcp6'):
        for row in (proc / 'net' / table).read_text().splitlines()[1:]:
            fields = row.split()
            if fields[3] == '0A' and int(fields[1].split(':')[1], 16) == port:
                sockets.append(fields[9])
    links = set()
    for fd in (proc / 'fd').iterdir():
        try:
            links.add(os.readlink(fd))
        except FileNotFoundError:
            pass
    require(len(sockets) == 1 and f'socket:[{sockets[0]}]' in links, (pid, port, sockets))
    return dict(pid=int(pid), port=port, inode=int(sockets[0]), binary=binary.name, services=services)


def capture(phase):
    folder = Path(os.environ['RESULTS']) / 'native-stream'
    folder.mkdir(exist_ok=True)
    mode = os.environ['RESTORE_RUST_PEERS']
    active = listener(sys.argv[2], 7234, modes[mode])
    before = folder / 'before.json'
    if phase == 'before':
        before.write_text(json.dumps(active))
        return
    require(phase in ('after', 'restart') and json.loads(before.read_text()) == active, active)
    standby = listener(sys.argv[3], 8234, successor if phase == 'restart' else receiver)
    trace = json.load(sys.stdin)
    trace.update(identity=identity, mode=mode, active=active, standby=standby)
    if receiver_path == 'baseline':
        (folder / 'trace.json').write_text(json.dumps(trace, indent=2))
        return
    trace['receiver_path'] = receiver_path
    if phase == 'after':
        (folder / 'ack.json').write_text(json.dumps(trace, indent=2))
        return
    trace['ack_standby'] = json.loads((folder / 'ack.json').read_text())['standby']
    (folder / 'trace.json').write_text(json.dumps(trace, indent=2))


def pair():
    reports = {}
    for mode, implementation in modes.items():
        folder = Path('captures') / ('stream-evidence-native-' + mode)
        trace = json.loads((folder / 'trace.json').read_text())
        require(trace['identity'] == identity and trace['mode'] == mode, trace)
        require(trace['active'] == json.loads((folder / 'before.json').read_text()), trace)
        owners = [('active', 7234, implementation), ('standby', 8234, successor)]
        if receiver_path != 'baseline':
            owners.append(('ack_standby', 8234, receiver))
        for role, port, impl in owners:
            owner = trace[role]
            binary = 'temporal-server-go' if impl == 'go' else 'temporal-server'
            require(owner['binary'] == binary and owner['port'] == port and owner['inode'] > 0, owner)
            require(owner['services'] == (['worker', 'matching', 'history'] if impl == 'go' else ['history']), owner)
        require(trace['method'] == '/temporal.server.api.historyservice.v1.HistoryService/StreamWorkflowReplicationMessages', trace)
        require(trace['peer'] == '127.0.0.1:7234' and trace['reader'] == 8589934593, trace)
        require(all(trace[key] for key in ('namespace', 'workflow', 'run')) and trace['events'] == 2, trace)
        for left, right in [('first', 'replay'), ('source', 'delivered')]:
            require(re.fullmatch('[0-9a-f]{64}', trace[left]) and trace[left] == trace[right], trace)
        initial, replay, final = trace['epochs']
        start, unchanged, ack = trace['checkpoints']
        first_bound, replay_bound = trace['bounds']
        require(initial < replay <= final and 0 < start == unchanged <= trace['task'] < ack, trace)
        require(trace['task'] < min(first_bound, replay_bound), trace)
        if receiver_path == 'baseline':
            require('receiver_path' not in trace and 'ack_standby' not in trace, trace)
            reports[implementation] = trace
            continue
        prior = json.loads((folder / 'ack.json').read_text())
        require(prior['receiver_path'] == trace['receiver_path'] == receiver_path, trace)
        require(prior['standby'] == trace['ack_standby'] and all(
            prior[key] == trace[key] for key in ('identity', 'mode', 'active', 'method', 'peer', 'reader',
                                                 'namespace', 'workflow', 'run', 'events', 'task', 'epochs',
                                                 'bounds', 'checkpoints', 'first', 'replay', 'source', 'delivered')), trace)
        old, new = prior['standby'], trace['standby']
        require(all(old[key] > 0 and new[key] > 0 and old[key] != new[key] for key in ('pid', 'inode')), trace)
        if successor != receiver:
            require(trace['closed_epoch'] >= trace['restart_epoch'] and trace['closed_next'] > trace['restart_next'], trace)
        require(trace['restart_epoch'] > final and trace['restart_next'] >= ack, trace)
        require(trace['restored'] == trace['source'] and trace['closed_events'] == 3 and
                re.fullmatch('[0-9a-f]{64}', trace['closed']) and trace['closed'] != trace['source'] and
                trace['closed'] == trace['terminated'], trace)
        reports[implementation] = trace
    Path('stream-evidence.json').write_text(json.dumps(reports, indent=2))
    print(json.dumps(reports))


modes = {'go': 'go', 'sender': 'rust'}
receiver_path = os.environ.get('NATIVE_RECEIVER_PATH') or 'baseline'
require(receiver_path in ('baseline', 'go-go', 'go-rust', 'rust-go'), receiver_path)
receiver, successor = ('go', 'go') if receiver_path == 'baseline' else receiver_path.split('-')
identity = {key: os.environ[key] for key in ('GITHUB_SHA', 'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT')}
identity['go'] = '6f1263af4e13f70502187053004d4680d582e043'
root = Path(__file__).resolve().parents[2]
for directory, revision in [(root, identity['GITHUB_SHA']), (root / 'go', identity['go'])]:
    require(subprocess.check_output(['git', '-C', directory, 'rev-parse', 'HEAD'], text=True).strip() == revision, directory)
if sys.argv[1] == 'pair':
    pair()
else:
    capture(sys.argv[1])
