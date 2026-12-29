"""Verify the public batch result, individual effects and actual Worker ownership."""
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
count = 11 if chain else 3
targets = [f'target-{i}' for i in range(1, count + 1)]
query_mode = os.getenv('CANARY_BATCH_QUERY') == 'true'
capped = os.getenv('CANARY_BATCH_CAP') == 'true'
require(not chain or capped, 'chain requires cap')
require(not capped or query_mode, 'cap requires query')
controls = ['control', 'targetX-1'] if query_mode else ['control']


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
    require(peers == data['after.json'] and set(peers) == set(sdk['ROLES']), 'service set')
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
        require(job['query'] == proof['query'] == query and not job.get('executions')
                and proof['namespace'] == ns and int(job['totalOperationCount']) == count, 'query')
        for key, names in [('all', targets + controls), ('selected', targets)]:
            pages = proof[key]
            require([len(page) for page in pages] == [2] * (len(names) // 2) + [1], 'preflight pages')
            require({k: v for page in pages for k, v in page.items()} == {prefix+t: ids[t] for t in names}, 'targets')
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
            require(len(tasks) >= 2 and all(t['identity'] == owner for t in tasks), 'workflow owner')
            start, = [e for e in events if 'activityTaskStartedEventAttributes' in e]
            activity = start['activityTaskStartedEventAttributes']
            end, = [e['activityTaskCompletedEventAttributes'] for e in events if 'activityTaskCompletedEventAttributes' in e]
            require(activity['identity'] == owner and activity['attempt'] == 1 and end['identity'] == owner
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
for arm in ('gggg', 'gggr'):
    data = sdk['read'](root / arm)
    if query_mode:
        log, = (root / arm).glob('*-frontend-go.log')
        data['trace'] = [line for line in log.read_text().splitlines() if line.startswith(('batch-page ', 'batch-cap ', 'batch-at '))]
        if capped:
            namespace = data['before.json']['worker']['namespace']
            require((root / arm / 'visibility-cap.yaml').read_text() ==
                    f'frontend.visibilityMaxPageSize:\n  - value: 2\n    constraints:\n      namespace: {namespace}\n' +
                    (f'worker.batcherConcurrency:\n  - value: 1\n    constraints:\n      namespace: {namespace}\n' if chain else ''),
                    'wrong namespace cap')
    result, owner = check(data, arm, hostname)
    ids = data['runs.json']
    ns = data['before.json']['worker']['namespace']
    require(ns not in namespaces and seen.isdisjoint(ids.values()), 'shared evidence')
    namespaces.add(ns)
    seen.update(ids.values())
    if arm == 'gggg':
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
    if query_mode:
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
(root / 'comparison.json').write_text(json.dumps(baseline, indent=2) + '\n')
