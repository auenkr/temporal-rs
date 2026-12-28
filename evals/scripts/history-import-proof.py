"""Verify one active import or passive redrive window on the disposable runner."""
import json
import os
from pathlib import Path
import subprocess
import sys

phase, method, side, raw = sys.argv[1:]
port, count = {'ImportWorkflowExecution': (7234, 2), 'ReplicateEventsV2': (8234, 4)}[method]
root = Path(os.environ['GITHUB_WORKSPACE'])
pin = subprocess.check_output(['git', '-C', root / 'go', 'rev-parse', 'HEAD'], text=True).strip()
if pin != '6f1263af4e13f70502187053004d4680d582e043' or side not in ('go', 'rust') or side != os.environ['SECOND']:
    raise RuntimeError((pin, side))
results = Path(os.environ['RESULTS'])
directory = results / 'global-direct' / method
pids = json.loads(raw)
if set(pids) != {'frontend', 'history', 'matching', 'worker'}:
    raise RuntimeError(pids)
proof = dict(commit=os.environ['GITHUB_SHA'], go=pin, services={})
for service, pid in pids.items():
    proc = Path('/proc') / str(pid)
    exe = (proc / 'exe').resolve(strict=True)
    impl = side if service == 'history' else 'go'
    args = ['--allow-no-auth', 'start']
    group = [service]
    if port == 8234:
        args = ['--config-file', str(results / 'standby.yaml')] + args
        if service in ('worker', 'matching') or (service == 'history' and side == 'go'):
            group = ['worker', 'matching'] + (['history'] if side == 'go' else [])
            if pid != pids['worker']:
                raise RuntimeError(pids)
    for name in group:
        args.extend(['--service', name])
    if not exe.samefile(os.environ[impl.upper() + '_SERVER']) or (proc / 'cmdline').read_bytes().split(b'\0')[1:] != [arg.encode() for arg in args] + [b'']:
        raise RuntimeError((service, pid, exe))
    proof['services'][service] = dict(pid=pid, executable=str(exe), impl=impl)

history = Path('/proc') / str(pids['history'])
listeners = []
for table in ('tcp', 'tcp6'):
    for line in (history / 'net' / table).read_text().splitlines()[1:]:
        fields = line.split()
        if fields[3] == '0A' and int(fields[1].split(':')[1], 16) == port:
            listeners.append(fields[9])
links = set()
for fd in (history / 'fd').iterdir():
    try:
        links.add(os.readlink(fd))
    except FileNotFoundError:
        pass
if len(listeners) != 1 or f'socket:[{listeners[0]}]' not in links:
    raise RuntimeError(listeners)
address = f'127.0.0.1:{port}'
proof['listener'] = dict(address=address, inode=listeners[0])
target = directory / 'target.json'
if phase == 'before':
    target.write_text(json.dumps(proof, indent=2))
elif phase == 'after' and json.loads(target.read_text()) == proof:
    rows = [json.loads(line) for line in (directory / 'calls.jsonl').read_text().splitlines()]
    expected = dict(method='/temporal.server.api.historyservice.v1.HistoryService/' + method,
                    peer=address, code='OK', message='')
    if rows != [expected] * count:
        raise RuntimeError((method, len(rows)))
    print('global direct verified', method, side, address, count)
else:
    raise RuntimeError('direct window identity changed')
