"""Verify the live public listener before and after a scenario, including restarts."""
import json
import os
from pathlib import Path
import sys

out, pid, config, address, phase = sys.argv[1:]
port = int(address.split(":")[1])
assert port in (7233, 8233)
proc = Path('/proc') / pid
exe = (proc / 'exe').resolve(strict=True)
expected = Path(os.environ[os.environ['FRONTEND_IMPL'].upper() + '_SERVER'])
args = (proc / 'cmdline').read_bytes().split(b'\0')
expected_args = [b'--allow-no-auth', b'start', b'--service', b'frontend', b'']
expected_args[:0] = [b'--config-file', os.fsencode(config)]
if not exe.samefile(expected) or args[1:] != expected_args:
    raise RuntimeError((pid, exe, args))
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
folder = Path(out) / str(port)
folder.mkdir(parents=True, exist_ok=True)
target = folder / 'target.json'
proof = dict(commit=os.environ['GITHUB_SHA'], phase=os.environ['FRONTEND_IMPL'],
             scenario='frontend_bootstrap', pid=int(pid), executable=str(exe),
             inode=int(listeners[0]), address=address, clusters=2, other_services='go')
if phase == 'before':
    target.write_text(json.dumps(proof, indent=2))
elif proof != json.loads(target.read_text()):
    raise RuntimeError('Frontend process changed during bootstrap')
print(phase, proof)
