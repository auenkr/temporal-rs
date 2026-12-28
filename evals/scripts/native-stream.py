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
    swap = os.environ.get('NATIVE_SOURCE_SWAP')
    if swap:
        sender = modes[mode][0] if phase == 'original' else ('rust' if swap == 'go' else 'go')
        active = listener(sys.argv[2], 7234, sender)
        receiver = 'rust' if os.environ.get('NATIVE_RUST_RECEIVER') == 'true' else 'go'
        standby = listener(sys.argv[3], 8234, receiver)
        require(active['services'] == standby['services'] == ['history'], active)
        trace = json.load(sys.stdin)
        trace.update(identity=identity, mode=swap, active=active, standby=standby)
        (folder / f'{phase}.json').write_text(json.dumps(trace, indent=2))
        return
    active = listener(sys.argv[2], 7234, modes[mode][0])
    if phase in ('cut1', 'cut2', 'recovered'):
        receiver = modes[mode][1]
        if phase == 'cut2' and os.environ.get('NATIVE_CRASH_SWAP') == 'true':
            receiver = 'go' if receiver == 'rust' else 'rust'
        standby = listener(sys.argv[3], 8234, receiver)
        require(standby['services'] == ['history'], standby)
        trace = json.load(sys.stdin)
        trace.update(identity=identity, mode=mode, active=active, standby=standby)
        (folder / f'{phase}.json').write_text(json.dumps(trace, indent=2))
        return
    before = folder / 'before.json'
    if phase == 'before':
        before.write_text(json.dumps(active))
        return
    require(phase in ('after', 'cold', 'restart') and json.loads(before.read_text()) == active, active)
    successor = 'rust' if phase == 'restart' and os.environ.get('NATIVE_RUST_TAKEOVER') == 'true' else modes[mode][1]
    if go_takeover:
        successor = 'go' if phase == 'restart' else 'rust'
    standby = listener(sys.argv[3], 8234, successor)
    trace = json.load(sys.stdin)
    trace.update(identity=identity, mode=mode, active=active, standby=standby)
    if modes[mode][1] == 'go':
        trace['receiver_path'] = 'rust-go' if go_takeover else (
            'go-rust' if os.environ.get('NATIVE_RUST_TAKEOVER') == 'true' else 'go-go')
    if phase == 'after' and modes[mode][1] == 'go':
        (folder / 'ack.json').write_text(json.dumps(trace, indent=2))
        return
    if phase == 'restart':
        trace['ack_standby'] = json.loads((folder / 'ack.json').read_text())['standby']
    path = 'cold.json' if phase == 'cold' else 'trace.json'
    (folder / path).write_text(json.dumps(trace, indent=2))


def pair(receiver):
    require(receiver in ("go", "rust", "go-rust", "rust-go"), receiver)
    require(go_takeover == (receiver == 'rust-go'), receiver)
    successor = receiver.split('-')[-1]
    original_receiver = receiver.split('-')[0]
    receiver = 'go' if go_takeover else original_receiver
    reports = {}
    for mode, (implementation, destination) in modes.items():
        if destination != receiver:
            continue
        folder = Path('captures') / ('stream-evidence-native-' + mode)
        trace = json.loads((folder / 'trace.json').read_text())
        require(trace['identity'] == identity and trace['mode'] == mode, trace)
        require(trace['active'] == json.loads((folder / 'before.json').read_text()), trace)
        owners = [('active', 7234, implementation), ('standby', 8234, successor)]
        if receiver == 'go':
            owners.append(('ack_standby', 8234, original_receiver))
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
        if receiver == 'rust':
            cold = json.loads((folder / 'cold.json').read_text())
            require(cold['identity'] == identity and cold['mode'] == mode and cold['active'] == trace['active'], cold)
            require(cold['epoch'] > final and cold['checkpoint'] >= ack, cold)
            require(cold['events'] == 2 and cold['closedEvents'] == 3, cold)
            for key in ('port', 'binary', 'services'):
                require(cold['standby'][key] == trace['standby'][key], cold)
            for key in ('pid', 'inode'):
                require(cold['standby'][key] != trace['standby'][key], cold)
            trace['cold'] = cold
        else:
            prior = json.loads((folder / 'ack.json').read_text())
            require(prior['receiver_path'] == trace['receiver_path'] == f'{original_receiver}-{successor}', trace)
            require(prior['standby'] == trace['ack_standby'] and all(
                prior[key] == trace[key] for key in ('identity', 'mode', 'active', 'method', 'peer', 'reader',
                                                     'namespace', 'workflow', 'run', 'events', 'task', 'epochs',
                                                     'bounds', 'checkpoints', 'first', 'replay', 'source', 'delivered')), trace)
            old, new = prior['standby'], trace['standby']
            if successor != original_receiver:
                require(trace['closed_epoch'] >= trace['restart_epoch'] and trace['closed_next'] > trace['restart_next'], trace)
            require(all(old[key] > 0 and new[key] > 0 and old[key] != new[key] for key in ('pid', 'inode')), trace)
            require(trace['restart_epoch'] > final and trace['restart_next'] >= ack, trace)
            require(trace['restored'] == trace['source'] and trace['closed_events'] == 3 and
                    re.fullmatch('[0-9a-f]{64}', trace['closed']) and trace['closed'] != trace['source'] and
                    trace['closed'] == trace['terminated'], trace)
        reports[implementation] = trace
    require(set(reports) == {'go', 'rust'}, reports)
    Path('stream-evidence.json').write_text(json.dumps(reports, indent=2))
    print(json.dumps(reports))


def source_pair(scenario):
    require(scenario in ('abrupt', 'abrupt-go', 'graceful'), scenario)
    reports = {}
    go, rust = 'temporal-server-go', 'temporal-server'
    for mode, order in [('control', (go, go)), ('go', (go, rust)), ('sender', (rust, go))]:
        folder = Path('captures') / ('stream-evidence-crash-' + mode)
        records = [json.loads((folder / f'{phase}.json').read_text()) for phase in ('original', 'replacement', 'recovered')]
        first, replay, final = records
        for trace in records:
            require(trace['mode'] == mode and trace['identity'] == identity, trace)
            for key in ('standby', 'run', 'task', 'digest'):
                require(trace[key] == first[key], trace)
        receiver = rust if scenario == 'abrupt' else go
        require(first['standby']['binary'] == receiver and re.fullmatch('[0-9a-f]{64}', first['digest']), first)
        if scenario in ('abrupt', 'abrupt-go'):
            require(final['killedPID'] == first['active']['pid'] and final['offlineNext'] == final['initial'], final)
        require((first['active']['binary'], replay['active']['binary']) == order, records)
        require(replay['active'] == final['active'] and replay['epoch'] > first['epoch'], records)
        for key in ('pid', 'inode'):
            require(first['active'][key] != replay['active'][key], records)
        require(first['next'] == replay['next'] == final['initial'] and final['checkpoints'] == [final['initial']] * 2, records)
        require(0 < final['initial'] <= final['task'] < min(first['held'], replay['held'], final['durable']), records)
        require(final['events'] == 2 and final['closedEvents'] == 3, final)
        reports[mode] = records
    Path('stream-evidence.json').write_text(json.dumps(reports, indent=2))
    print(json.dumps(reports))


def crash_pair(replacement):
    require(replacement in ('same', 'swap'), replacement)
    reports = {}
    for mode, binary in [('go', 'temporal-server-go'), ('receiver', 'temporal-server')]:
        folder = Path('captures') / ('stream-evidence-crash-' + mode)
        records = [json.loads((folder / f'{phase}.json').read_text()) for phase in ('cut1', 'cut2', 'recovered')]
        first, second, final = records
        middle = binary
        if replacement == 'swap':
            middle = 'temporal-server' if mode == 'go' else 'temporal-server-go'
        for trace, expected in zip(records, (binary, middle, binary), strict=True):
            require(trace['mode'] == mode and trace['identity'] == identity, trace)
            require(trace['active']['binary'] == 'temporal-server-go' and trace['standby']['binary'] == expected, trace)
            for key in ('active', 'run', 'task', 'digest'):
                require(trace[key] == first[key], trace)
        for key in ('pid', 'inode'):
            require(len({trace['standby'][key] for trace in records}) == 3, records)
        require(re.fullmatch('[0-9a-f]{64}', first['digest']), first)
        require(final['checkpoints'] == [final['initial']] * 2 and final['rowsAfterKill'] == ['absent', '3'], final)
        require(0 < final['initial'] <= final['task'] < final['durable'] and second['held'] > final['task'], records)
        require(final['events'] == 2 and final['closedEvents'] == 3, final)
        reports[mode] = records
    Path('stream-evidence.json').write_text(json.dumps(reports, indent=2))
    print(json.dumps(reports))


go_takeover = os.environ.get('NATIVE_GO_TAKEOVER') == 'true'
require(not go_takeover or os.environ.get('NATIVE_RUST_TAKEOVER') != 'true', 'conflicting takeover directions')
modes = {'go': ('go', 'go'), 'sender': ('rust', 'go'),
         'receiver': ('go', 'rust'), 'history': ('rust', 'rust')}
identity = {key: os.environ[key] for key in ('GITHUB_SHA', 'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT')}
identity['go'] = '6f1263af4e13f70502187053004d4680d582e043'
root = Path(__file__).resolve().parents[2]
for directory, revision in [(root, identity['GITHUB_SHA']), (root / 'go', identity['go'])]:
    require(subprocess.check_output(['git', '-C', directory, 'rev-parse', 'HEAD'], text=True).strip() == revision, directory)
if sys.argv[1] == 'source-pair':
    source_pair(sys.argv[2])
elif sys.argv[1] == 'crash-pair':
    crash_pair(sys.argv[2])
elif sys.argv[1] == 'pair':
    pair(sys.argv[2] if len(sys.argv) > 2 else 'go')
else:
    capture(sys.argv[1])
