"""Verify the public batch result, individual effects and actual Worker ownership."""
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
chain = os.getenv('CANARY_BATCH_CHAIN') == 'true'
swap = os.getenv('CANARY_BATCH_SWAP') == 'true'
restart = os.getenv('CANARY_BATCH_RESTART') == 'true'
aligned = os.getenv('CANARY_BATCH_ALIGNED') == 'true'
explicit = os.getenv('CANARY_BATCH_EXPLICIT_SWAP') == 'true'
membership = os.getenv('CANARY_BATCH_MEMBERSHIP') == 'true'
require(not membership or (aligned and not explicit), 'membership requires query barrier')
require(not explicit or aligned, 'explicit requires barrier')
require(not aligned or (swap and not restart), 'aligned requires cross-language swap')
require(not restart or swap, 'restart requires swap')
require(not swap or chain, 'swap requires chain')
count = 11 if chain else 3
targets = [f'target-{i}' for i in range(1, count + 1)]
query_mode = os.getenv('CANARY_BATCH_QUERY') == 'true'
capped = os.getenv('CANARY_BATCH_CAP') == 'true'
require(not chain or capped, 'chain requires cap')
require(not capped or query_mode, 'cap requires query')
controls = ['control', 'targetX-1'] if query_mode else ['control']


def aligned_ledger(data, ns, rows, expected):
    for p in (data['partial.json'], data['stopped.json']):
        require((p['SuccessCount'], p['Visible']) == ((0, 3) if explicit else (2, 3) if membership else (2, 2)), 'misaligned progress')
    directory = root / arm
    requested = set(data['requested.json'])
    require(len(requested) == len(data['requested.json']) == (3 if explicit or membership else 2)
            and (explicit or membership or requested == set(rows[0][3].rstrip(',').split(',')))
            and requested <= expected, 'outage page')
    ledger = sdk['read'](directory / 'outage')
    ids = data['runs.json']
    require(set(ledger) == {ids[t]+'.json' for t in targets + controls}, 'outage ledger')
    for t in targets + controls:
        key = f'{ns}-{t}/{ids[t]}'
        events = ledger[ids[t]+'.json']['events']
        require(sum('workflowExecutionCancelRequestedEventAttributes' in e for e in events) == int(key in requested),
                'outage requests')
    held = {p.name[5:]: p.read_text() for p in directory.glob('held-*')}
    aborted = {p.name[8:]: p.read_text() for p in directory.glob('aborted-*')}
    require(held and held == aborted and set(held.values()) <= expected - requested, 'aborted requests')
    forwarded = [line.split() for line in data['trace'] if line.startswith('batch-forward ')]
    if explicit or membership:
        phases = [[], []]
        for _, scope, seq, key, ts, request_id in forwarded:
            require(scope == ns and seq not in held and key in expected, 'forward scope')
            phase = int(int(ts) > data['stopped.json']['At'])
            require(phase == int(int(seq) > 3), 'forward phase')
            workflow, run = key.split('/')
            want = uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job:cancel:{workflow}:{run}')
            require(request_id == str(want), 'request ID')
            phases[phase].append(key)
        if membership:
            require(sorted(phases[0]) == sorted(requested) and sorted(phases[1]) == sorted(expected - requested),
                    'membership forwarding')
            print(arm, 'forwarded=3+8 replayed=0 held_aborted=', len(held))
            return
        require(sorted(phases[0]) == sorted(requested) and sorted(phases[1]) == sorted(expected), 'explicit replay')
        print(arm, 'saved=0 visible=3 cursor=empty forwarded=3+11 stable_ids=3 held_aborted=', len(held))
        return
    require(len(forwarded) == count and {key for _, _, _, key, _ in forwarded} == expected, 'forward ledger')
    for _, scope, seq, key, ts in forwarded:
        require(scope == ns and seq not in held and (int(seq) <= 2) == (key in requested)
                and (int(ts) < data['stopped.json']['At']) == (key in requested), 'forward phase')
    print(arm, 'outage=2 held_aborted=', len(held), 'forwarded=2+9 exclusions=2')


def membership_proof(data, ns, expected, rows, split):
    query = 'WorkflowId IN (' + ', '.join(f"'{ns}-{t}'" for t in targets) + ')'
    require(data['batch.json']['query'] == data['preflight.json']['query'] == query
            and not data['batch.json'].get('executions'), 'membership selector')
    adjusted = f"({query}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"
    requested = set(data['requested.json'])
    for stage, closed in [('before', set()), ('stopped', requested), ('final', expected)]:
        base = data[stage+'-base.json']
        active = data[stage+'-adjusted.json']
        require(base['query'] == query and active['query'] == adjusted, 'snapshot query')
        require(base['entries'] == {k: 'Canceled' if k in closed else 'Running' for k in expected}, 'base set')
        require(active['entries'] == {k: 'Running' for k in expected - closed}, 'active set')
    saved = set(rows[0][3].rstrip(',').split(','))
    require(len(saved) == 2 and saved < requested, 'checkpoint set')
    retry = []
    token = rows[0][2]
    for size, incoming, outgoing, items in rows[split:]:
        require(size == '1000' and token and incoming == token, 'retry cursor')
        token = outgoing
        retry.extend(items.rstrip(',').split(',') if items else [])
    require(not token and sorted(retry) == sorted(expected - requested), 'retry set')
    omitted, = requested - saved
    require(omitted in rows[1][3].rstrip(',').split(',') and split > 1, 'missing speculative row')
    print(arm, 'base=11/11/11 adjusted=11/8/0 saved=', sorted(saved), 'omitted=', omitted,
          'retry=8 accounted=', len(saved) + len(retry), 'reported=', data['batch.json']['completeOperationCount'])


def handoff(data, arm, hostname):
    first, last = data['before.json'], data['after.json']
    ns = first['worker']['namespace']
    old, new = first['worker'], last['worker']
    require(last == data['replacement.json'] and last == dict(first, worker=new), 'peer change')
    require(old['pid'] == data['reaped.json'] and new['pid'] > 0 and
            new['pid'] not in [p['pid'] for p in first.values()], 'worker PID')
    impl = 'rust' if arm == 'gggg' else 'go'
    if restart:
        impl = old['impl']
    require(new['namespace'] == ns and new['impl'] == impl and
            new['path'] == os.environ[impl.upper() + '_SERVER'], 'replacement binary')

    def identity(worker):
        host = hostname
        if worker['impl'] == 'rust':
            require(worker['batch_namespace'] == ns, 'replacement scope')
            host = 'rust-worker-' + str(worker['pid'])
        return f'temporal-system@{host}@{ns}'

    partial, stopped = data['partial.json'], data['stopped.json']
    run = data['runs.json']['cancel-job']
    for p in (partial, stopped):
        require(p['Run'] == run and p['Owner'] == identity(old) and p['Attempt'] == 1
                and p['TotalEstimate'] == count and p['ErrorCount'] == 0, 'partial heartbeat')
        if explicit:
            require(p['CurrentPage'] == p['SuccessCount'] == 0 and not p['PageToken'], 'explicit checkpoint')
        else:
            require(p['PageToken'] and 0 < p['SuccessCount'] == 2*p['CurrentPage'] < count, 'query checkpoint')
    require(0 < stopped['Visible'] < count and partial['CurrentPage'] <= stopped['CurrentPage'], 'stopped progress')
    events = data[run + '.json']['events']
    activity, = [e['activityTaskStartedEventAttributes'] for e in events if 'activityTaskStartedEventAttributes' in e]
    query = data['preflight.json']['query']
    key = f"({query}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')".encode().hex()
    if explicit:
        require(not any(line.startswith(f'batch-page {ns} {key} ') for line in data['trace']), 'unexpected worker query')
        require(activity['identity'] == identity(new) and activity['attempt'] == 2, 'retry owner')
        expected = {f'{ns}-{t}/{data["runs.json"][t]}' for t in targets}
        aligned_ledger(data, ns, [], expected)
        data['second'] = identity(new)
        print(arm, 'first=', identity(old), 'second=', identity(new), 'attempt=2 reported=', data['batch.json'].get('completeOperationCount', 0))
        return
    groups = []
    for tag in ('batch-page', 'batch-cap', 'batch-at'):
        prefix = f'{tag} {ns} {key} '
        groups.append([line for line in data['trace'] if line.startswith(prefix)])
    pages, caps, stamps = groups
    if membership:
        # SDK snapshot reads request two. Worker requests are capped from 1000.
        pages = [line for line in pages if line.split(' ')[3] == '1000']
        groups[0] = pages
    rows = [line.split(' ')[3:] for line in pages]
    require(len(pages) == len(stamps) == len(caps) and
            [line.split(' ')[3:] for line in caps] == [[r[0], '2', *r[1:]] for r in rows], 'raw cap')
    times = [int(line.split()[3]) for line in stamps]
    require(times == sorted(set(times)) and [line.split()[4] for line in stamps] ==
            ['in=' + r[1] for r in rows], 'raw times')
    split = sum(t < stopped['At'] for t in times)
    cut = stopped['CurrentPage']
    require(cut <= split < len(rows), 'missing replacement fetch')
    for p in (partial, stopped):
        require(rows[p['CurrentPage']-1][2] == base64.b64decode(p['PageToken']).hex(), 'heartbeat cursor')
    matched = rows[split][1] == rows[cut-1][2]
    print(arm, 'first=', stopped['Owner'], 'second=', activity['identity'], 'attempt=', activity['attempt'],
          'saved=', stopped['SuccessCount'], 'visible=', stopped['Visible'], 'resumed=', matched,
          'reported=', data['batch.json'].get('completeOperationCount', 0), 'raw_pages=', len(rows))
    if restart:
        require((stopped['SuccessCount'], stopped['Visible']) == (2, 3), 'unmatched checkpoint gap')
    require(matched, 'resume token')
    require(activity['identity'] == identity(new) and activity['attempt'] == 2, 'retry owner')
    for name in targets + controls:
        history = data[data['runs.json'][name] + '.json']['events']
        require(sum('workflowExecutionCancelRequestedEventAttributes' in e for e in history) == int(name in targets),
                'handoff cancel count')
        status = 'CANCELED' if name in targets else 'COMPLETED'
        require(history[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_EXECUTION_' + status, 'handoff terminal')
    print(arm, 'retry owner verified, exact 11 target cancellations and two exclusions, retry rows=',
          [len(r[3].rstrip(',').split(',')) if r[3] else 0 for r in rows[split:]])
    issued = []
    for i, (size, incoming, outgoing, items) in enumerate(rows[:split]):
        require(size == '1000' and incoming == (rows[i-1][2] if i else ''), 'first cursor')
        issued.extend(items.rstrip(',').split(','))
    expected = {f'{ns}-{t}/{data["runs.json"][t]}' for t in targets}
    require(len(set(issued)) == len(issued) and set(issued) <= expected, 'first selection')
    if aligned:
        aligned_ledger(data, ns, rows, expected)
    if membership:
        membership_proof(data, ns, expected, rows, split)
    # Discard only speculative reads after the durable checkpoint. The
    # committed prefix plus retry must still account for all eleven targets.
    data['trace'] = [line for group in groups for line in group[:cut] + group[split:]]
    data['second'] = identity(new)


def verify_pages(arm, ns, query, ids, data):
    lines = data['trace']
    adjusted = f"({query}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"
    marker = f'batch-page {ns} {adjusted.encode().hex()} '
    pages = [line[len(marker):].split(' ') for line in lines if line.startswith(marker)]
    size, lengths = (2, [2, 1]) if arm == 'gggr' else (1000, [3])
    if capped:
        size, lengths = 1000, [2] * (count // 2) + [1]
    require(len(pages) == len(lengths), f'wrong worker pages {arm}: {pages}')
    returned = set()
    cursor, pairs = '', []
    for index, (requested, incoming, outgoing, rows) in enumerate(pages):
        require(int(requested) == size and incoming == cursor, 'worker cursor')
        require(bool(outgoing) == (index + 1 < len(pages)), 'worker continuation')
        require(outgoing not in returned, 'repeated cursor')
        returned.add(outgoing)
        cursor = outgoing
        items = rows.rstrip(',').split(',')
        require(len(items) == lengths[index], 'worker page length')
        pairs.extend(items)
    require(sorted(pairs) == sorted(f'{ns}-{t}/{ids[t]}' for t in targets), 'worker targets')
    if capped:
        cap = f'batch-cap {ns} {adjusted.encode().hex()} '
        observed = [line[len(cap):].split(' ') for line in lines if line.startswith(cap)]
        require(observed == [[requested, '2', *rest] for requested, *rest in pages], 'effective worker cap')

    if chain:
        marker = f'batch-at {ns} {adjusted.encode().hex()} '
        stamps = [line[len(marker):].split() for line in lines if line.startswith(marker)]
        require([token for _, token in stamps] == ['in=' + page[1] for page in pages], 'fetch tokens')
        times = [int(t) for t, _ in stamps]
        require(times == sorted(set(times)) and times[0] > 0, 'fetch times')
        proof = data['canceled-counts.json']
        require(proof['filter'] == f"({query}) AND ExecutionStatus = 'Canceled'", 'count filter')
        samples = proof['samples']
        last, previous = 0, 0
        for t, n in samples:
            require(type(t) is int and type(n) is int and t > last and previous <= n <= count, 'count sample')
            last, previous = t, n
        require(previous == count, 'final count')
        before = [max((n for t, n in samples if t < at), default=0) for at in times]
        require(all(n <= 2*i for i, n in enumerate(before)), 'count exceeds fetched rows')
        require(len(set(before) - {0}) >= 2, 'missing cancellation overlap')
        return before


def check(data, arm, hostname):
    peers = data['before.json']
    require((swap or peers == data['after.json']) and set(peers) == set(sdk['ROLES']), 'service set')
    ns = peers['worker']['namespace']
    require(ns.startswith('evals-canary-') and len({p['pid'] for p in peers.values()}) == 4, 'namespace')
    for role, letter in zip(sdk['ROLES'], arm, strict=True):
        service = peers[role]
        impl = 'go' if letter == 'g' else 'rust'
        require(service['namespace'] == ns and service['impl'] == impl and service['pid'] > 0
                and service['path'] == os.environ[impl.upper() + '_SERVER'], 'service identity')
    if arm == 'gggr':
        require(peers['worker']['batch_namespace'] == ns, 'batch scope')
        hostname = 'rust-worker-' + str(peers['worker']['pid'])
    owner = f'temporal-system@{hostname}@{ns}'
    ids = data['runs.json']
    prefix = ns + '-' if query_mode else ''
    require(set(ids) == set(targets + controls + ['cancel-job']) and len(set(ids.values())) == len(ids), 'runs')
    job = data['batch.json']
    require(job['jobId'] == prefix + 'cancel-job' and job['state'] == 'BATCH_OPERATION_STATE_COMPLETED'
            and job['operationType'] == 'BATCH_OPERATION_TYPE_CANCEL_WORKFLOW'
            and int(job['completeOperationCount']) == count and int(job.get('failureOperationCount', 0)) == 0,
            'job result')
    require(job['identity'] == 'batch-canceler' and job['reason'] == 'scoped cancellation', 'requester')
    if query_mode:
        proof = data['preflight.json']
        query = f"WorkflowId STARTS_WITH '{prefix}target-' AND WorkflowType = 'BatchTarget'"
        if membership:
            query = 'WorkflowId IN (' + ', '.join(f"'{ns}-{t}'" for t in targets) + ')'
        require(proof['query'] == query and proof['namespace'] == ns and int(job['totalOperationCount']) == count, 'query')
        if explicit:
            require(not job.get('query') and [(x['businessId'], x['runId']) for x in job['executions']] ==
                    [(prefix+t, ids[t]) for t in targets], 'explicit IDs')
            samples = data['canceled-counts.json']
            require(samples['filter'] == f"({query}) AND ExecutionStatus = 'Canceled'" and
                    samples['samples'][-1][1] == count, 'final count')
        else:
            require(job['query'] == query and not job.get('executions'), 'query selector')
        for key, names in [('all', targets + controls), ('selected', targets)]:
            pages = proof[key]
            require([len(page) for page in pages] == [2] * (len(names) // 2) + [1], 'preflight pages')
            require({k: v for page in pages for k, v in page.items()} == {prefix+t: ids[t] for t in names}, 'targets')
        if not explicit:
            data['before_fetch'] = verify_pages(arm, ns, query, ids, data)
    else:
        require([(x['businessId'], x['runId']) for x in job['executions']] == [(t, ids[t]) for t in targets], 'targets')
    listed, = data['list.json']['operationInfo']
    require(all(listed[key] == job[key] for key in ('jobId', 'operationType', 'state')), 'list')
    for name in controls:
        control = data[name+'-open.json']['workflowExecutionInfo']
        require(control['execution'] == dict(workflowId=prefix+name, runId=ids[name])
                and control['status'] == 'WORKFLOW_EXECUTION_STATUS_RUNNING', 'open control')
    visible = data['visibility.json']['executions']
    require(len(visible) == len(targets + controls) and {x['execution']['workflowId'] for x in visible} == {prefix+n for n in targets + controls},
            'public visibility')
    result = {}
    for name, run in ids.items():
        require(str(uuid.UUID(run)) == run, 'run ID')
        events = data[run + '.json']['events']
        types = [e['eventType'] for e in events]
        require([int(e['eventId']) for e in events] == list(range(1, len(events) + 1)), 'history gap')
        require(not any(t.endswith(('_FAILED', '_TIMED_OUT', '_TERMINATED')) for t in types), 'task failure')
        status = 'CANCELED' if name in targets else 'COMPLETED'
        require(types[-1] == 'EVENT_TYPE_WORKFLOW_EXECUTION_' + status, 'terminal')
        cancels = [e['workflowExecutionCancelRequestedEventAttributes'] for e in events
                   if 'workflowExecutionCancelRequestedEventAttributes' in e]
        require(len(cancels) == int(name in targets), 'cancel count')
        if cancels:
            require(cancels[0]['identity'] == job['identity'] and cancels[0]['cause'] == job['reason'], 'cancel source')
        if name == 'cancel-job':
            tasks = [e['workflowTaskStartedEventAttributes'] for e in events if 'workflowTaskStartedEventAttributes' in e]
            second = data['second'] if swap else owner
            require(len(tasks) >= 2 and tasks[0]['identity'] == owner and tasks[-1]['identity'] == second
                    and all(t['identity'] in (owner, second) for t in tasks), 'workflow owner')
            start, = [e for e in events if 'activityTaskStartedEventAttributes' in e]
            activity = start['activityTaskStartedEventAttributes']
            end, = [e['activityTaskCompletedEventAttributes'] for e in events if 'activityTaskCompletedEventAttributes' in e]
            require(activity['identity'] == second and activity['attempt'] == (2 if swap else 1) and end['identity'] == second
                    and end['startedEventId'] == start['eventId']
                    and end['scheduledEventId'] == activity['scheduledEventId'], 'activity owner')
        else:
            row, = [v for v in visible if v['execution']['workflowId'] == prefix + name]
            require(row['execution']['runId'] == run and row['status'] == 'WORKFLOW_EXECUTION_STATUS_' + status
                    and row['closeTime'], 'target visibility')
        result[name] = [status, len(cancels)]
    return result, owner


root = Path(sys.argv[1])
hostname = (root / 'hostname.txt').read_text().strip()
seen, namespaces = set(), set()
failures = []
baseline = None
for arm in ('gggg', 'gggr'):
    data = sdk['read'](root / arm)
    if query_mode:
        log, = (root / arm).glob('*-frontend-go.log')
        data['trace'] = [line for line in log.read_text().splitlines() if line.startswith(('batch-page ', 'batch-cap ', 'batch-at ', 'batch-forward '))]
        if capped:
            namespace = data['before.json']['worker']['namespace']
            require((root / arm / 'visibility-cap.yaml').read_text() ==
                    f'frontend.visibilityMaxPageSize:\n  - value: 2\n    constraints:\n      namespace: {namespace}\n' +
                    (f'worker.batcherConcurrency:\n  - value: 1\n    constraints:\n      namespace: {namespace}\n' if chain else ''),
                    'wrong namespace cap')
    if swap:
        try:
            handoff(data, arm, hostname)
            result, owner = check(data, arm, hostname)
        except (ValueError, KeyError, IndexError) as err:
            print(arm, 'handoff failed', err)
            failures.append(arm)
            continue
    else:
        result, owner = check(data, arm, hostname)
    ids = data['runs.json']
    ns = data['before.json']['worker']['namespace']
    require(ns not in namespaces and seen.isdisjoint(ids.values()), 'shared evidence')
    namespaces.add(ns)
    seen.update(ids.values())
    if baseline is None:
        baseline = result
    require(result == baseline, 'different outcomes')
    for reason in ('job result', 'targets', 'cancel source', 'cancel count', 'terminal', 'activity owner'):
        bad = copy.deepcopy(data)
        events = bad[ids['target-1'] + '.json']['events']
        cancel = next(e for e in events if 'workflowExecutionCancelRequestedEventAttributes' in e)
        if reason == 'job result':
            bad['batch.json']['completeOperationCount'] = '2'
        elif reason == 'targets':
            if query_mode:
                page = bad['preflight.json']['selected'][0]
                page[next(iter(page))] = ids['control']
            else:
                bad['batch.json']['executions'][0]['runId'] = ids['control']
        elif reason == 'cancel source':
            cancel['workflowExecutionCancelRequestedEventAttributes']['identity'] = owner
        elif reason == 'cancel count':
            bad[ids['control'] + '.json']['events'][0].update(
                workflowExecutionCancelRequestedEventAttributes=cancel['workflowExecutionCancelRequestedEventAttributes'])
        elif reason == 'terminal':
            events[-1]['eventType'] = 'EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED'
        else:
            starts = bad[ids['cancel-job'] + '.json']['events']
            next(e['activityTaskStartedEventAttributes'] for e in starts if 'activityTaskStartedEventAttributes' in e)['identity'] = 'other'
        try:
            check(bad, arm, hostname)
        except ValueError as err:
            require(str(err) == reason, 'wrong rejection')
        else:
            raise ValueError('accepted ' + reason)
    print(arm, owner, f'batch=completed success={count} errors=0 requested={count} canceled={count} control=untouched controls=6')
    if explicit:
        bad = copy.deepcopy(data)
        bad['batch.json']['executions'][0]['runId'] = ids['control']
        try:
            check(bad, arm, hostname)
        except ValueError as err:
            require(str(err) == 'explicit IDs', 'wrong target rejection')
        else:
            raise ValueError('accepted wrong explicit run')
        print(arm, 'wrong explicit run rejected exclusions=2')
    elif query_mode:
        if arm == 'gggr' or capped:
            bad = copy.deepcopy(data)
            adjusted = f"({data['batch.json']['query']}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"
            marker = f'batch-page {ns} {adjusted.encode().hex()} '
            indices = [i for i, line in enumerate(data['trace']) if line.startswith(marker)]

            def reject(bad, reason):
                try:
                    check(bad, arm, hostname)
                except ValueError as err:
                    require(str(err).startswith(reason), f'wrong rejection {err}')
                else:
                    raise ValueError('accepted ' + reason)

            for page in indices[1:]:
                bad = copy.deepcopy(data)
                fields = bad['trace'][page].split(' ')
                fields[4] = ''
                bad['trace'][page] = ' '.join(fields)
                reject(bad, 'worker cursor')
            print(arm, 'missing worker continuation rejected', len(indices)-1)
            if chain:
                bad = copy.deepcopy(data)
                del bad['trace'][indices[2]]
                reject(bad, 'wrong worker pages')
                for field, reason in [(5, 'repeated cursor'), (6, 'worker targets')]:
                    bad = copy.deepcopy(data)
                    fields = bad['trace'][indices[1]].split(' ')
                    fields[field] = bad['trace'][indices[0]].split(' ')[field]
                    bad['trace'][indices[1]] = ' '.join(fields)
                    reject(bad, reason)
                bad = copy.deepcopy(data)
                bad['canceled-counts.json']['samples'] = bad['canceled-counts.json']['samples'][-1:]
                reject(bad, 'missing cancellation overlap')
                print(arm, 'pages=6 transitions=5 visible_canceled_before=', data['before_fetch'],
                      'chain_rejections=9')
        observed = 'worker_size=2 rows=2+1 cursor=matched' if arm == 'gggr' else 'worker_size=1000 rows=3'
        if capped:
            observed = 'worker_size=1000 effective=2 rows=2+1 cursor=matched'
        if chain:
            print(arm, 'untargeted=2 preflight_all=2+2+2+2+2+2+1 preflight_selected=2+2+2+2+2+1',
                  'worker_size=1000 effective=2 rows=2+2+2+2+2+1 cursor=matched')
            continue
        print(arm, 'untargeted=2 preflight_all=2+2+1 preflight_selected=2+1', observed)
require(not failures, f'failed arms {failures}')
(root / 'comparison.json').write_text(json.dumps(baseline, indent=2) + '\n')
