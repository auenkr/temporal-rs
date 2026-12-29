"""Compare isolated SDK filestore producers after live deletion."""
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

sdk = runpy.run_path(str(Path(__file__).with_name('check-sdk-canary.py')))
require = sdk['require']
swap = os.getenv('CANARY_ARCHIVE_SWAP') == 'true'
cursor = os.getenv('CANARY_ARCHIVE_CURSOR') == 'true'
transfer = os.getenv('CANARY_ARCHIVE_HISTORY') == 'true'
post = os.getenv('CANARY_POSTARCHIVE') == 'true'
writer = post or os.getenv('CANARY_PREARCHIVE') == 'true'
require(not writer or not swap, 'fixed Frontend required')
require(not transfer or swap, 'event transfer requires replacement')
require(not cursor or swap, 'cursor requires replacement')
names = ('archive-target', 'archive-control')


def verify_cursor(data, namespace):
    first = data['cursor-1.json']
    second = data['cursor-2.json']
    require(first['nextPageToken'] != second['nextPageToken'] and
            base64.b64decode(first['nextPageToken'], validate=True) == data['saved_token'], 'saved token')
    # Sequentially started workflows close in reverse listing order.
    require(first['executions'] == data['archive-control-visibility.json']['executions']
            and second['executions'] == data['archive-target-visibility.json']['executions'], 'reference order')
    for stage in ('', 'replacement-'):
        token = first['nextPageToken'] if stage else ''
        for i in range(2 if stage else 1, 4):
            key = f'{stage}cursor-{i}'
            req = data[key+'-request.json']
            require(req['namespace'] == namespace and req['pageSize'] == 1 and
                    req['query'] == "WorkflowType = 'ArchiveEcho' AND ExecutionStatus = 'Completed'", 'cursor scope')
            require(req.get('nextPageToken', '') == token, 'cursor input')
            page = data[key+'.json']
            if i == 3:
                require(not page.get('executions') and not page.get('nextPageToken'), 'terminal page')
            else:
                require(page['executions'] == data[f'cursor-{i}.json']['executions'], 'resumed record')
                token = page.get('nextPageToken')
                require(token and token != req.get('nextPageToken'), 'cursor progress')


def verify_events(data, ns, name):
    execution = data[name+'-visibility.json']['executions'][0]['execution']
    first = data[name+'-events-1.json']
    saved = first.get('nextPageToken')
    require(saved and base64.b64decode(saved, validate=True) == data[name+'.token'], 'saved event token')
    for stage in ('', 'replacement-'):
        events = list(first['history']['events']) if stage else []
        token = saved if stage else ''
        seen = set()
        for i in range(2 if stage else 1, 33):
            key = f'{stage}{name}-events-{i}'
            req, page = data[key+'-request.json'], data[key+'.json']
            require(req['namespace'] == ns and req['execution'] == execution
                    and req['maximumPageSize'] == 1 and not req.get('skipArchival'), 'event scope')
            require(req.get('nextPageToken', '') == token and token not in seen, 'event input')
            seen.add(token)
            require(page.get('archived') is True and page['history']['events'], 'archived page')
            events.extend(page['history']['events'])
            token = page.get('nextPageToken', '')
            if not token:
                break
        require(not token, 'event terminal')
        require(events == data[name+'-live.json']['events'], 'event sequence join')


def verify(data, arm):
    peers = data['before.json']
    end = 'completed-peers.json' if writer else 'drained-peers.json' if swap else 'after.json'
    require(peers == data[end] and set(peers) == set(sdk['ROLES']), 'peer continuity')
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
    if writer:
        after = data['after.json']
        replacement = after['history']
        other = 'rust' if arm[1] == 'g' else 'go'
        require(after == data['replacement.json'] == dict(peers, history=replacement), 'peer continuity')
        require(replacement['pid'] > 0 and replacement['pid'] not in {p['pid'] for p in peers.values()}
                and replacement['impl'] == other and replacement['namespace'] == ns
                and replacement['path'] == os.environ[other.upper()+'_SERVER'], 'writer identity')
        expected = sorted(r['execution']['workflowId']+'|'+r['execution']['runId'] for r in visible)
        require(data['pending'] == data['closed'] == expected, 'pending runs')
        require(data['markers'] == [ns]*4, 'release order')
        require(config['workflowExecutionRetentionTtl'] == '60s', 'retention')
    if post:
        files = data['published']
        require(len(files) == 4 and all(sum(k.endswith(ext) for k in files) == 2
                for ext in ('.history', '.visibility')), 'publication')
        require(files == data['outage'] == data['retained'], 'archive contents')
        census = data['census.json']
        require(not census.get('nextPageToken') and len(census['executions']) == 2 and
                sorted(census['executions'], key=lambda r: r['execution']['workflowId']) ==
                [data[n+'-visibility.json']['executions'][0] for n in sorted(names)], 'archive census')
    if swap:
        after = data['after.json']
        replacement = after['frontend']
        other = 'rust' if arm[0] == 'g' else 'go'
        require(after == data['replacement.json'] == dict(peers, frontend=replacement), 'peer continuity')
        require(replacement['pid'] > 0 and replacement['pid'] not in {p['pid'] for p in peers.values()}
                and replacement['impl'] == other and replacement['namespace'] == ns
                and replacement['path'] == os.environ[other.upper()+'_SERVER'], 'replacement')
        require(data['deleted.json'] == dict(executions=0, current_executions=0, executions_visibility=0)
                and int(data['replacement-drained.json'].get('count', 0)) == 0, 'primary removal')
        for kind in ('history', 'visibility'):
            for suffix in ('ArchivalUri', 'ArchivalState'):
                require(config[kind+suffix] == data['replacement-config.json'][kind+suffix], 'same store')
        for name in names:
            require(data['replacement-'+name+'-archived.json'] == data[name+'-live.json'], 'second history')
            page = data['replacement-'+name+'-visibility.json']
            require(page.get('nextPageToken') and page['executions'] == data[name+'-visibility.json']['executions'],
                    'second visibility')
    if transfer:
        for name in names:
            verify_events(data, ns, name)
    if cursor:
        verify_cursor(data, ns)
    return ns, runs


root = Path(sys.argv[1])
namespaces, seen = set(), set()
failed = []
for arm in ('gggg', 'rggg', 'grgg', 'rrgg'):
    try:
        data = sdk['read'](root / arm)
        if cursor:
            data['saved_token'] = (root / arm / 'page-one.token').read_bytes()
        if transfer:
            for name in names:
                data[name+'.token'] = (root / arm / (name+'.token')).read_bytes()
        if writer:
            for key in ('pending', 'closed'):
                data[key] = (root / arm / (key+'.txt')).read_text().splitlines()
            data['markers'] = [(root / arm / key).read_text() for key in ('ready', 'reaped', 'released', 'resume')]
        if post:
            for key in ('published', 'outage', 'retained'):
                data[key] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                             for p in (root / arm / key).iterdir()}
        ns, runs = verify(data, arm)
        require(ns not in namespaces and runs.isdisjoint(seen), 'shared evidence')
        namespaces.add(ns)
        seen.update(runs)
        controls = ['archive mismatch', 'archive identity', 'drain', 'peer continuity']
        if swap:
            controls.extend(['replacement', 'primary removal', 'same store', 'second history', 'second visibility'])
        if cursor:
            controls.extend(['saved token', 'cursor input', 'resumed record', 'terminal page', 'cursor scope'])
        if transfer:
            controls.extend(['saved event token', 'event scope', 'event input', 'archived page', 'event sequence join'])
        if writer:
            controls.extend(['writer identity', 'pending runs', 'release order'])
        if post:
            controls.extend(['publication', 'archive contents', 'archive census'])
        for reason in controls:
            bad = copy.deepcopy(data)
            if reason == 'archive mismatch':
                bad['archive-target-archived.json']['events'].pop()
            elif reason == 'archive identity':
                bad['archive-target-visibility.json'] = bad['archive-control-visibility.json']
            elif reason == 'drain':
                bad['drained.json']['count'] = '1'
            elif reason == 'replacement':
                for key in ('replacement.json', 'after.json'):
                    bad[key]['frontend'] = bad['before.json']['frontend']
            elif reason == 'primary removal':
                bad['deleted.json']['executions'] = 1
            elif reason == 'same store':
                bad['replacement-config.json']['visibilityArchivalUri'] += '-other'
            elif reason == 'second history':
                bad['replacement-archive-target-archived.json']['events'].pop()
            elif reason == 'second visibility':
                bad['replacement-archive-target-visibility.json'] = bad['replacement-archive-control-visibility.json']
            elif reason == 'saved token':
                bad['saved_token'] = b''
            elif reason == 'cursor input':
                bad['replacement-cursor-2-request.json']['nextPageToken'] = ''
            elif reason == 'resumed record':
                bad['replacement-cursor-2.json']['executions'] = bad['cursor-1.json']['executions']
            elif reason == 'terminal page':
                bad['replacement-cursor-3.json']['nextPageToken'] = bad['cursor-1.json']['nextPageToken']
            elif reason == 'cursor scope':
                bad['replacement-cursor-2-request.json']['query'] = ''
            elif reason == 'saved event token':
                bad['archive-target.token'] = b''
            elif reason == 'event scope':
                bad['replacement-archive-target-events-2-request.json']['execution']['runId'] = 'wrong'
            elif reason == 'event input':
                bad['replacement-archive-target-events-2-request.json']['nextPageToken'] = ''
            elif reason == 'archived page':
                bad['replacement-archive-target-events-2.json']['archived'] = False
            elif reason == 'event sequence join':
                bad['replacement-archive-target-events-2.json']['history']['events'][0]['eventId'] = '1'
            elif reason == 'writer identity':
                for key in ('replacement.json', 'after.json'):
                    bad[key]['history'] = bad['before.json']['history']
            elif reason == 'pending runs':
                bad['pending'].pop()
            elif reason == 'release order':
                bad['markers'].pop()
            elif reason == 'publication':
                bad['published'].popitem()
            elif reason == 'archive contents':
                bad['retained'][next(iter(bad['retained']))] = 'changed'
            elif reason == 'archive census':
                bad['census.json']['executions'][1] = bad['census.json']['executions'][0]
            else:
                bad['after.json']['history']['pid'] = 0
            try:
                verify(bad, arm)
            except ValueError as err:
                require(str(err) == reason, 'wrong rejection')
            else:
                raise ValueError('accepted '+reason)
        if cursor:
            print(arm, 'archive cursor matched reference=1+1+0 replacement=1+0 unique=2')
        if transfer:
            print(arm, 'archive event tokens matched=2 joined=2 terminal=2')
        if post:
            print(arm, 'postarchive timers=2 files_unchanged=4 unique_records=2')
        print(arm, f'archival.history=2 archival.visibility=2 completed=2 primary=0 controls={len(controls)} readers={1+int(swap)}')
    except (KeyError, ValueError, TypeError, OSError) as err:
        print(arm, 'archive evidence failed', err)
        failed.append(arm)
require(not failed, f'failed arms {failed}')
