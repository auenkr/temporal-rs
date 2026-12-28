"""Replay only the two supplemental standby archives from run 52186084166."""

import hashlib
import io
import re
import subprocess
import zipfile


ROWS = {
    'go': (18006567999, '69510555fdd546c23651012bc1f573c129f897ed8a42e9257b209d70bb5a96ea',
           '32677', 'bin/temporal-server-go'),
    'rust': (18007421206, '4c4b219bb41f47ecb6a5a47df33c3e71a825dd74406b1f6c5370162c29b53b66',
             '32451', 'rust/target/debug/temporal-server'),
}


def validate(owner, text):
    _, _, pid, binary = ROWS[owner]
    trace = (f'ReplicateEventsV2 OK standby={owner} peer=127.0.0.1:8234 '
             f'pid={pid} binary=/home/runner/work/temporal-rs/temporal-rs/{binary}')
    state = f'go retries -> {owner} passive retained original events'
    records = [re.sub(r'^\s*import_test\.go:\d+: ', '', line) for line in text.splitlines()
               if 'ReplicateEventsV2' in line or 'passive retained original events' in line
               or line.startswith(('--- PASS:', '--- FAIL:'))]
    if records[:6] != [trace] * 5 + [state] or len(records) != 7:
        raise ValueError('invalid standby deliveries or final state')
    if not re.fullmatch(r'--- PASS: TestHistoryImport \([0-9.]+s\)', records[-1]):
        raise ValueError('missing successful test completion')


def replay(owner):
    artifact, digest, pid, binary = ROWS[owner]
    data = subprocess.check_output(['gh', 'api', f'repos/auenkr/temporal-rs/actions/artifacts/{artifact}/zip'])
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('unexpected archive digest')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if archive.namelist().count('import.log') != 1:
            raise ValueError('expected one import.log')
        text = archive.read('import.log').decode()
    validate(owner, text)
    print(f'{owner} artifact={artifact} digest={digest} pid={pid} accepted')
    mutations = {
        'peer': ('peer=127.0.0.1:8234', 'peer=127.0.0.1:7234'),
        'pid-drift': (f'pid={pid} binary=', 'pid=1 binary='),
        'pid-substitution': (f'pid={pid} binary=', 'pid=2 binary='),
        'executable': (f'/{binary}', '/bin/unexpected'),
        'owner': (f'standby={owner}', 'standby=other'),
        'missing-delivery': ('ReplicateEventsV2 OK', 'missing'),
        'state': ('passive retained original events', 'missing state'),
        'completion': ('--- PASS: TestHistoryImport', '--- FAIL: TestHistoryImport'),
    }
    for name, (old, new) in mutations.items():
        changed = text.replace(old, new, 1 if name in ('pid-drift', 'missing-delivery') else -1)
        try:
            validate(owner, changed)
        except ValueError:
            print(f'{owner} rejected {name}')
        else:
            raise RuntimeError(f'{owner} accepted {name}')


if __name__ == '__main__':
    for implementation in ROWS:
        replay(implementation)
