"""Correlate ordinary child_workflow completions without altering the strict inventory."""
from collections import Counter
import json
import os
from pathlib import Path
import sys


def read(folder, name):
    return [json.loads(line) for line in (folder / name).read_text().splitlines()]


def key(row):
    return json.dumps(row, sort_keys=True)


def check_cleanup(folder, child):
    rows = read(folder, 'child-cleanup.jsonl')
    assert len(rows) >= 2
    first = rows[0]
    assert first['run'] == child['run'] and first['task'] > 0
    identity = ('run', 'partition', 'store', 'key', 'subqueue', 'pass', 'task', 'digest')
    level = (first['pass'], first['task'])
    acked = deleted = None
    for row in rows:
        assert all(row[k] == first[k] for k in identity), row
        if (row['ack_pass'], row['ack']) >= level:
            if acked is None:
                acked = row['elapsed_ms']
        else:
            assert acked is None, row
        if not row['present']:
            if deleted is None:
                deleted = row['elapsed_ms']
        else:
            assert deleted is None, row
    print('child cleanup observations', folder.name, first['partition'], 'ack_ms', acked, 'absent_ms', deleted)
    if '--ack-control' in sys.argv:
        logs = folder.parent.parent / (dict(zip(
            ('go-matching-go', 'go-matching-rust', 'go-matching-go-same', 'go-matching-rust-same'),
            ('baseline', 'rust_matching', 'go_same', 'rust_same')))[folder.name] + '-logs')
        history = (logs / '02-history-go.log').read_text().splitlines()
        matching = next(logs.glob('05-matching-*.log')).read_text().splitlines()
        name = child['workflow']
        physical = f'/_sys/{name}/1'
        ack_first = os.getenv('CHILD_ACK_FIRST') == 'true'
        probe = physical if ack_first or folder.name.endswith('-same') else f'/_sys/{name}/2'
        assert first['partition'] == physical
        assert f"child-route {name} {child['run']} {physical}" in history
        fresh = [line.split() for line in history if line.startswith(f'child-route probe-{name} ')]
        idle = os.getenv('CHILD_IDLE_RELOAD') == 'true'
        if idle:
            assert not fresh
        else:
            assert len(fresh) == 1 and fresh[0][3] == probe, fresh
        explicit = [line.split() for line in matching if line.startswith(f"child-ack {child['run']} ")]
        print('explicit task acknowledgement', explicit, 'fresh placement', fresh)
        assert len(explicit) == 1 and explicit[0][2:5] == [physical, str(first['task']), '1'], explicit
        if ack_first:
            assert explicit[0][5:] == ['1', 'false'], explicit
            if idle:
                assert acked is not None and deleted is None and rows[-1]['elapsed_ms'] >= 110000
                routes = [line for line in history if line.startswith('child-route ') and name in line]
                assert len(routes) == 1, routes
                assert [line.split() for line in matching if line.startswith('child-ack ') and line.split()[2] == physical] == explicit
                stops = []
                for line in matching:
                    if not line.startswith('{') or physical not in line:
                        continue
                    event = json.loads(line)
                    if event.get('queue', event.get('task-queue-name')) == physical and event.get('msg') in (
                            'stopped physical queue', 'Stopped physicalTaskQueueManager'):
                        stops.append(event['cause'])
                assert stops and stops[0] == 'Idle', stops
                samples = read(folder, 'child-idle.jsonl')
                assert all(r['partition'] == physical and r['run'] == child['run'] for r in samples)
                assert samples[0]['phase'] == 'retained' and samples[1]['phase'] == 'unloaded'
                assert samples[1]['elapsed_ms'] >= 330000
                assert samples[-3]['phase'] == 'reloaded' and samples[-3]['lease'] > samples[1]['lease']
                assert [r['phase'] for r in samples[-2:]] == ['after-poll', 'after-checkpoint']
                assert all(r['ack'] >= first['task'] for r in samples)
                print('idle reload', folder.name, stops, samples)
                return
            if os.getenv('CHILD_SECOND_ACK') == 'true':
                # Separate intervention. Require the original 110s miss as a precondition.
                assert acked is not None and deleted is None and rows[-1]['elapsed_ms'] >= 110000
                follow = read(folder, 'second-ack.jsonl')
                assert len(follow) >= 2
                run, task = follow[0]['run'], follow[0]['task']
                assert run != child['run'] and task > rows[-1]['ack']
                assert all(r['partition'] == physical and r['key'] == first['key'] and
                           r['child'] == child['run'] and r['run'] == run and r['task'] == task for r in follow)
                assert f'child-route durable-{name} {run} {physical}' in history
                acks = [line.split() for line in matching if line.startswith('child-ack ') and line.split()[2] == physical]
                assert len(acks) == 2 and acks[0] == explicit[0], acks
                assert acks[1][1:5] == [run, physical, str(task), '1'], acks
                assert int(acks[1][5]) >= task and acks[1][6] == 'true', acks
                assert all(r['ack'] >= task and r['rows'] == 0 for r in follow[-2:])
                print('passive 110s FAILED, durable follow-up', folder.name, acks[1],
                      'empty_ms', next(r['elapsed_ms'] for r in follow if r['rows'] == 0),
                      'persisted_ms', next(r['elapsed_ms'] for r in follow if r['ack'] >= task))
                return
    assert acked is not None and deleted is not None and max(acked, deleted) <= rows[-2]['elapsed_ms'], rows[-1]


def check(folder, side, matching='go'):
    method = '/temporal.server.api.historyservice.v1.HistoryService/RespondWorkflowTaskCompleted'
    calls = [r for r in read(folder, 'calls.jsonl')
             if r['scenario'] == 'child_workflow' and r['method'] == method]
    tasks = read(folder, 'child-tasks.jsonl')
    children = read(folder, 'child-events.jsonl')
    assert calls and children
    assert Counter(map(key, calls)) == Counter(key(t['call']) for t in tasks)
    by_run = {child['run']: child for child in children}
    assert len(by_run) == len(children)
    if '--before-pickup' in sys.argv:
        target = json.loads((folder / 'child_workflow' / 'history-baseline' / side / 'target.json').read_text())
        assert target['commit'] == os.environ['GITHUB_SHA']
        assert target['listener']['address'] == '127.0.0.1:7234'
        if '--matching-pair' in sys.argv:
            assert target['matching_listener']['address'] == '127.0.0.1:7235'
            assert target['matching_listener']['inode'] != target['listener']['inode']
        for service, impl in dict(history=side, frontend='go', matching=matching, worker='go').items():
            assert target['services'][service]['impl'] == impl
        if os.getenv('CHILD_MATCHING_SWAP') == 'true':
            new = json.loads((folder / 'child_workflow' / 'history-baseline' / side / 'replacement.json').read_text())
            receiver = {'go': 'rust', 'rust': 'go'}[matching]
            assert new['services']['matching']['impl'] == receiver
            assert new['services']['matching']['pid'] != target['services']['matching']['pid']
            assert new['matching_listener']['address'] == '127.0.0.1:7235'
            assert new['listener'] == target['listener']
            print('child takeover history', side, 'matching', matching, 'to', receiver)
        assert len(children) == int(os.environ['ITERATIONS'])
        for child in children:
            assert child['close'] == 3 and child['run'] and child['workflow'].startswith('unpolled-')
            assert not any(t['workflow'] == child['workflow'] for t in tasks)
            if os.getenv('CHILD_CRASH_CLEANUP') == 'true':
                check_cleanup(folder, child)
    for task in tasks:
        assert set(task) == {'workflow', 'run', 'scheduled', 'started', 'attempt', 'call', 'service_code'}
        call = task['call']
        assert call['caller'] == 'frontend' and call['peer'] == '127.0.0.1:7234'
        assert task['run'] and task['workflow']
        if call['code'] != 'OK':
            assert task['run'] in by_run, task
            assert call['message'] == 'Workflow task not found.' and task['service_code'] == 'NotFound', task
        else:
            assert task['service_code'] == 'OK'
    for run, child in by_run.items():
        events = child['events']
        assert [e['id'] for e in events] == list(range(1, child['close'] + 1)), child
        assert events[-1]['type'] == 'WorkflowExecutionTerminated' and events[-1]['parent_close']
        assert [e['type'] for e in events[:2]] == ['WorkflowExecutionStarted', 'WorkflowTaskScheduled']
        replies = [t for t in tasks if t['run'] == run]
        middle = events[2:-1]
        if not middle:
            assert not replies
            outcome = 'closed before pickup'
        else:
            start, result = middle
            assert start['type'] == 'WorkflowTaskStarted' and start['scheduled'] == 2
            assert (result['scheduled'], result['started']) == (2, 3)
            outcome = result['type']
            assert outcome in ('WorkflowTaskCompleted', 'WorkflowTaskFailed')
            assert len(replies) == 1, (child, replies)
            task = replies[0]
            assert task['workflow'] == child['workflow']
            assert (task['scheduled'], task['started'], task['attempt']) == (2, 3, 1)
            assert (task['call']['code'] == 'OK') == (outcome == 'WorkflowTaskCompleted')
        print('child identity', side, run, outcome, 'close', child['close'], 'replies', len(replies), 'matching', matching)


if __name__ == '__main__':
    root = Path(sys.argv[1]) / 'history-peers'
    if '--matching-pair' in sys.argv:
        assert '--before-pickup' in sys.argv
        if '--ack-control' in sys.argv:
            failures = []
            for suffix in (('',) if os.getenv('CHILD_ACK_FIRST') == 'true' else ('', '-same')):
                for matching in ('go', 'rust'):
                    folder = root / f'go-matching-{matching}{suffix}'
                    try:
                        check(folder, 'go', matching)
                    except AssertionError as err:
                        failures.append((folder.name, str(err)))
            assert not failures, failures
            sys.exit(0)
        pairs = [('go', 'go'), ('go', 'rust'), ('rust', 'rust')]
        if os.getenv('CHILD_MATCHING_SWAP') == 'true':
            pairs.append(('rust', 'go'))
        for owner, matching in pairs:
            check(root / f'{owner}-matching-{matching}', owner, matching)
    else:
        for owner in ('go', 'rust'):
            check(root / owner, owner)
