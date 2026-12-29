"""Compare isolated SDK filestore producers after live deletion."""
import base64
import copy
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

sdk = runpy.run_path(str(Path(__file__).with_name('check-sdk-canary.py')))
require = sdk['require']
names = ('archive-target', 'archive-control')


def verify(data, arm):
    peers = data['before.json']
    require(peers == data['after.json'] and set(peers) == set(sdk['ROLES']), 'peer continuity')
    ns = peers['history']['namespace']
    require(ns.startswith('evals-archive-') and len({p['pid'] for p in peers.values()}) == 4, 'namespace')
    for role, letter in zip(sdk['ROLES'], arm, strict=True):
        peer = peers[role]
        impl = 'go' if letter == 'g' else 'rust'
        require(peer['impl'] == impl and peer['namespace'] == ns and peer['pid'] > 0
                and peer['path'] == os.environ[impl.upper()+'_SERVER'], 'binary')
    config = data['config.json']
    for kind in ('history', 'visibility'):
        uri = config[kind+'ArchivalUri']
        require(config[kind+'ArchivalState'] == 'ARCHIVAL_STATE_ENABLED'
                and uri.startswith('file://' + os.environ['RUNNER_TEMP'] + '/sdk-archive-')
                and uri.endswith('/'+kind), 'filestore')
    visible = data['visible.json']['executions']
    require(len(visible) == 2 and {r['execution']['workflowId'] for r in visible} == set(names), 'live IDs')
    require(int(data['drained.json'].get('count', 0)) == 0, 'drain')
    runs = set()
    for name in names:
        live = data[name+'-live.json']['events']
        require(live == data[name+'-archived.json']['events'], 'archive mismatch')
        require([int(e['eventId']) for e in live] == list(range(1, len(live)+1)), 'gap')
        require([e['eventType'].removeprefix('EVENT_TYPE_') for e in live] == [
            'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
            'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED'], 'event sequence')
        result = live[-1]['workflowExecutionCompletedEventAttributes']['result']['payloads']
        require(len(result) == 1 and json.loads(base64.b64decode(result[0]['data'])) == 'archived-'+name, 'result')
        page = data[name+'-visibility.json']
        require(len(page['executions']) == 1 and page['nextPageToken'], 'filtered page')
        row = page['executions'][0]
        original, = [v for v in visible if v['execution']['workflowId'] == name]
        require(row['execution'] == original['execution'], 'archive identity')
        run = row['execution']['runId']
        require(str(uuid.UUID(run)) == run and run not in runs, 'distinct run')
        runs.add(run)
        require(row['type']['name'] == 'ArchiveEcho' and int(row['historyLength']) == len(live)
                and row['status'] == 'WORKFLOW_EXECUTION_STATUS_COMPLETED' and row['closeTime'], 'closed record')
        require(json.loads(base64.b64decode(row['memo']['fields']['fixture']['data'])) == name, 'memo')
    return ns, runs


root = Path(sys.argv[1])
namespaces, seen = set(), set()
failed = []
for arm in ('gggg', 'rggg', 'grgg', 'rrgg'):
    try:
        data = sdk['read'](root / arm)
        ns, runs = verify(data, arm)
        require(ns not in namespaces and runs.isdisjoint(seen), 'shared evidence')
        namespaces.add(ns)
        seen.update(runs)
        for reason in ('archive mismatch', 'archive identity', 'drain', 'peer continuity'):
            bad = copy.deepcopy(data)
            if reason == 'archive mismatch':
                bad['archive-target-archived.json']['events'].pop()
            elif reason == 'archive identity':
                bad['archive-target-visibility.json'] = bad['archive-control-visibility.json']
            elif reason == 'drain':
                bad['drained.json']['count'] = '1'
            else:
                bad['after.json']['history']['pid'] = 0
            try:
                verify(bad, arm)
            except ValueError as err:
                require(str(err) == reason, 'wrong rejection')
            else:
                raise ValueError('accepted '+reason)
        print(arm, 'archival.history=2 archival.visibility=2 completed=2 primary=0 controls=4')
    except (KeyError, ValueError, TypeError) as err:
        print(arm, 'archive evidence failed', err)
        failed.append(arm)
require(not failed, f'failed arms {failed}')
