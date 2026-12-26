"""Verify the live public listener before and after a scenario, including restarts."""
import os
from pathlib import Path
import sys

out, scenario, pid = sys.argv[1:]
proc = Path('/proc') / pid
exe = (proc / 'exe').resolve(strict=True)
expected = Path(os.environ[os.environ['FRONTEND_IMPL'].upper() + '_SERVER'])
args = (proc / 'cmdline').read_bytes().split(b'\0')
if not exe.samefile(expected) or args[1:] != [b'--allow-no-auth', b'start', b'--service', b'frontend', b'']:
    raise RuntimeError((pid, exe, args))
listeners = []
for table in ('tcp', 'tcp6'):
    for line in (proc / 'net' / table).read_text().splitlines()[1:]:
        fields = line.split()
        if fields[3] == '0A' and int(fields[1].split(':')[1], 16) == 7233:
            listeners.append(fields[9])
links = set()
for fd in (proc / 'fd').iterdir():
    try:
        links.add(os.readlink(fd))
    except FileNotFoundError:
        pass
if len(listeners) != 1 or f'socket:[{listeners[0]}]' not in links:
    raise RuntimeError((pid, listeners))
with (Path(out) / 'proof.tsv').open('a') as f:
    print(scenario, pid, exe, listeners[0], sep='\t', file=f)
