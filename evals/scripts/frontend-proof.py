"""Verify the live public listener before and after a scenario, including restarts."""
import os
from pathlib import Path
import sys

out, scenario, pid = sys.argv[1:]
proc = Path('/proc') / pid
exe = (proc / 'exe').resolve(strict=True)
impl = 'FRONTEND_IMPL'
if scenario == 'frontend_quota_peer' and os.environ.get('EVALS_SCENARIO') in ('frontend_rejoin', 'frontend_crash'):
    impl = 'FRONTEND_PEER_IMPL'
expected = Path(os.environ[os.environ[impl].upper() + '_SERVER'])
args = (proc / 'cmdline').read_bytes().split(b'\0')
expected_args = [b'--allow-no-auth', b'start', b'--service', b'frontend', b'']
if scenario.startswith('admin_remote/') and os.getenv('ADMIN_TRACE_CONFIG'):
    expected_args[:0] = [b'--config-file', os.fsencode(os.environ['ADMIN_TRACE_CONFIG'])]
if not exe.samefile(expected) or args[1:] != expected_args:
    raise RuntimeError((pid, exe, args))
peer = scenario == 'frontend_quota_peer'
port = 7333 if peer else 7233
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
    raise RuntimeError((pid, listeners))
with (Path(out) / ('peer-proof.tsv' if peer else 'proof.tsv')).open('a') as f:
    print(scenario, pid, exe, listeners[0], sep='\t', file=f)
