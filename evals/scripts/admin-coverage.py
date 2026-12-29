"""Pair public Admin completions within a verified namespace fixture window."""
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import sys

root = Path(sys.argv[1])
prefix = '/temporal.server.api.adminservice.v1.AdminService/'
inventory = dict(line.split('\t') for line in (root / 'inventory.tsv').read_text().splitlines() if line.startswith(prefix))
windows = {'admin_local': ('go', 'rust'), 'admin_remote': ('go', 'rust', 'go-return')}
proofs = defaultdict(list)
for line in (root / 'proof.tsv').read_text().splitlines():
    name, pid, exe, inode = line.split('\t')
    proofs[name].append((int(pid), exe, int(inode)))
calls = defaultdict(Counter)
for row in (root / 'calls.tsv').read_text().splitlines():
    name, path, code = row.split('\t')
    if path.startswith(prefix):
        if path not in inventory or name not in proofs:
            raise ValueError(row)
        calls[name][path, code] += 1

paired = set()
processes = set()
for scenario, phases in windows.items():
    for phase in phases:
        name = scenario + '/' + phase
        before, after = proofs[name]
        pid, exe, inode = before
        if before != after or pid <= 0 or inode <= 0 or pid in processes or not calls[name]:
            raise ValueError((name, proofs[name]))
        processes.add(pid)
        if scenario == 'admin_remote' and calls[name][prefix + 'StreamWorkflowReplicationMessages', 'OK'] != 2:
            raise ValueError('missing clean stream reconnect in ' + name)
        if scenario == "admin_remote":
            for method in ("SyncWorkflowState", "ReapplyEvents", "RefreshWorkflowTasks",
                           "GenerateLastHistoryReplicationTasks", "RebuildMutableState",
                           "DescribeTaskQueuePartition", "AddTasks", "RemoveTask"):
                if not calls[name][prefix + method, "OK"]:
                    raise ValueError((name, method, "missing positive"))
        if scenario == 'admin_remote':
            for method in ('AddSearchAttributes', 'CloseNamespaceRestore', 'MigrateSchedule', 'StartAdminBatchOperation'):
                if not calls[name][prefix + method, 'OK']:
                    raise ValueError(f'missing {method} success in {name}')
        if scenario == 'admin_remote':
            for method in ('GetDLQReplicationMessages', 'MergeDLQMessages', 'PurgeDLQMessages', 'GetDLQTasks',
                           'MergeDLQTasks', 'PurgeDLQTasks', 'DescribeDLQJob', 'CancelDLQJob'):
                if not calls[name][prefix + method, 'OK']:
                    raise ValueError((name, method, 'missing DLQ success'))
        folder = root / scenario / phase
        folder.mkdir(parents=True, exist_ok=True)
        metadata = dict(commit=os.environ['GITHUB_SHA'], phase=phase, scenario=scenario, pid=pid,
                        executable=exe, inode=inode, address='127.0.0.1:7233',
                        clusters=2 if scenario == 'admin_remote' else 1, other_services='go')
        (folder / 'target.json').write_text(json.dumps(metadata, indent=2))
        with (folder / 'calls.tsv').open('w') as out:
            for path, code in sorted(calls[name].elements()):
                print(scenario, path, code, sep='\t', file=out)
        print(name, 'calls', calls[name].total(), 'pid', pid, exe)
        if calls[name] != calls[scenario + '/go']:
            raise ValueError((name, calls[name] - calls[scenario + '/go'], calls[scenario + '/go'] - calls[name]))
    paired.update(calls[scenario + '/go'].keys() & calls[scenario + '/rust'].keys())

orders = [('go', 'go', 'go'), ('go', 'rust', 'go'), ('rust', 'go', 'rust')]
operations = ['Merge', 'Purge']
if os.environ.get('DLQ_PRIOR_ACK') == 'true':
    operations.append('Prior')
for operation, order in [(op, owners) for op in operations for owners in orders]:
    for index, owner in enumerate(order):
        name = f'admin_remote/dlq-{operation.lower()}-{order[0]}-{order[1]}-{index}/{owner}'
        before, after = proofs[name]
        pid, exe, inode = before
        expected_calls = Counter({(prefix + 'GetDLQMessages', 'OK'): 1})
        if index == 0:
            for method in (['Purge', 'Merge'] if operation == 'Prior' else [operation]):
                expected_calls[prefix + method + 'DLQMessages', 'OK'] += 1
        if before != after or pid <= 0 or inode <= 0 or pid in processes or calls[name] != expected_calls:
            raise ValueError((name, proofs[name], calls[name]))
        processes.add(pid)
        print(name, 'calls', calls[name].total(), 'pid', pid, exe)

seen = {path for path, code in paired}
ok = {path for path, code in paired if code == 'OK'}
for label, paths in [('paired', seen), ('OK', ok), ('error only', seen - ok),
                     ('streams', {p for p in seen if inventory[p] == 'stream'}),
                     ('unobserved', inventory.keys() - seen)]:
    print(label, len(paths), '/', len(inventory), ' '.join(sorted(p.removeprefix(prefix) for p in paths)))
for path, code in sorted(paired):
    print(inventory[path], path, code)
# The cluster lifecycle pair belongs to a separate destructive fixture.
expected = set(inventory) - {prefix + m for m in ('AddOrUpdateRemoteCluster', 'RemoveRemoteCluster')}
if not expected <= seen or (prefix + 'StreamWorkflowReplicationMessages', 'Unknown') not in paired:
    raise ValueError(sorted(expected - seen))
